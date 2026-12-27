use crate::prelude::*;
use crate::utils::BoxError;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use pattern::compiler::{PatternCompiler, TriggerContext};
use std::collections::HashMap;
use std::io::Write;
use std::sync::{
    Arc, LazyLock, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tokio::sync::Notify;
use tokio_stream::StreamExt;
use tracing::error;

mod cli;
mod coalesce;
mod database;
mod graph;
mod ingest;
mod metrics;
mod pattern;
mod prelude;
mod utils;
mod writer;

use crate::writer::{TouchedEdgeMap, TouchedVertexMap};

/// Convert one raw CSV cell to JSON. Most cells in a real dataset are plain
/// text, which always fails `serde_json::from_str` on the first byte of
/// parsing — so check the first byte cheaply first and only attempt the
/// full parse when it could plausibly start a JSON number, bool, null,
/// object, or array. Anything else (including an empty cell) goes straight
/// to a string, exactly as it would have after a failed parse.
fn csv_cell_to_json(v: &str) -> serde_json::Value {
    let looks_like_json = matches!(
        v.as_bytes().first(),
        Some(b'0'..=b'9' | b'-' | b'{' | b'[' | b't' | b'f' | b'n' | b'"')
    );
    if looks_like_json {
        serde_json::from_str(v).unwrap_or_else(|_| serde_json::Value::String(v.to_string()))
    } else {
        serde_json::Value::String(v.to_string())
    }
}

async fn scrape_source_data(
    path: String,
    tx: async_broadcast::Sender<Arc<serde_json::Value>>,
    notify: Arc<Notify>,
    bar: ProgressBar,
) {
    notify.notified().await;
    let file = tokio::fs::File::open(&path)
        .await
        .expect("Unable to open file");
    let mut rdr = csv_async::AsyncReader::from_reader(tokio::io::BufReader::new(file));
    let headers = rdr.headers().await.expect("Unable to read headers").clone();
    bar.set_position(headers.position().unwrap().byte());

    let mut records = rdr.into_records();
    let mut row_index: u64 = 0;
    while let Some(record) = records.next().await {
        let record = record.expect("Unable to read record");
        let byte_offset = record.position().map_or(0, |p| p.byte());

        let mut json_map: serde_json::Map<String, serde_json::Value> = headers
            .iter()
            .zip(record.iter())
            .map(|(k, v)| (k.to_string(), csv_cell_to_json(v)))
            .collect();

        json_map.insert(
            "_meerkat_meta".to_string(),
            serde_json::json!({
                "source": path,
                "csv": { "row_index": row_index, "byte_offset": byte_offset },
            }),
        );

        bar.set_position(byte_offset);
        row_index = row_index.saturating_add(1);

        // Wrapped once here: every receiver's own clone-on-recv (all but the
        // last waiter on the broadcast channel) becomes an `Arc::clone`
        // (refcount bump) instead of a deep JSON clone.
        let json = Arc::new(serde_json::Value::Object(json_map));
        if let Err(err) = tx.broadcast(json).await {
            let mut backoff = 1u64;
            let mut json = err.into_inner();
            loop {
                match tx.try_broadcast(json) {
                    Ok(_) => break,
                    Err(err) => {
                        error!("Failed to broadcast from {path}");
                        tokio::time::sleep(Duration::from_secs(backoff)).await;
                        backoff = (backoff * 2).min(64);
                        json = err.into_inner();
                    }
                }
            }
        }
    }
}

/// Parsed once instead of on every call — `parse_from_rfc3339` on a fixed
/// literal is otherwise redone ~120K times/run for no reason.
static SYNTHETIC_TIMESTAMP_BASE: LazyLock<chrono::DateTime<chrono::Utc>> = LazyLock::new(|| {
    chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z")
        .unwrap()
        .into()
});

/// FNV-1a hash of each distinct source path is cached — every record from the
/// same CSV file re-hashes the identical string otherwise, ~120K times/run
/// for only a handful of distinct paths.
static SOURCE_HASH_CACHE: LazyLock<Mutex<HashMap<String, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn synthetic_timestamp(content: &serde_json::Value) -> chrono::DateTime<chrono::Utc> {
    let meta = content.get("_meerkat_meta");
    let source = meta
        .and_then(|m| m.get("source"))
        .and_then(|v| v.as_str())
        .unwrap_or("");

    let hash = {
        let mut cache = SOURCE_HASH_CACHE.lock().unwrap();
        *cache.entry(source.to_string()).or_insert_with(|| {
            // FNV-1a 64-bit hash for a per-file time offset
            source.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
                (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
            })
        })
    };

    let csv = meta.and_then(|m| m.get("csv"));
    let row_millis = csv
        .and_then(|c| c.get("byte_offset").or_else(|| c.get("row_index")))
        .and_then(|v| v.as_u64())
        .unwrap_or(0)
        % 86_400_000;

    *SYNTHETIC_TIMESTAMP_BASE
        + chrono::Duration::seconds((hash % 86_400) as i64)
        + chrono::Duration::milliseconds(row_millis as i64)
}

/// Ensures `content` has a normalized RFC3339 `timestamp` field.
pub(crate) fn handle_timestamp(content: &mut serde_json::Value) {
    let parsed = match content.get("timestamp") {
        Some(serde_json::Value::String(s)) => chrono::DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.with_timezone(&chrono::Utc)),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .and_then(|t| chrono::DateTime::from_timestamp(t, 0)),
        _ => None,
    };
    // Computed lazily: the common case (an existing valid timestamp) never
    // needs the synthetic fallback (and its hash-cache lookup) at all.
    let timestamp = parsed.unwrap_or_else(|| synthetic_timestamp(content));
    if let Some(map) = content.as_object_mut() {
        map.insert("timestamp".to_string(), timestamp.to_rfc3339().into());
        // `_meerkat_meta` (including the full source path) is only needed to
        // derive the synthetic timestamp above — never persist it to the DB.
        map.remove("_meerkat_meta");
    }
}

fn resolve_path(path: &str, variables: &HashMap<String, String>) -> String {
    let p = variables.get(path).map_or(path, String::as_str);
    if let Some(rest) = p.strip_prefix('~')
        && let Some(home) = std::env::home_dir()
    {
        return format!("{}{rest}", home.display());
    }
    p.to_string()
}

/// Whether to prefix printed match lines with a wall-clock timestamp, based
/// on `RUST_LOG`'s presence. Read once (via `RUST_LOG`) for the process's
/// lifetime rather than threaded as a parameter through every call site.
static SHOW_TIME: LazyLock<bool> = LazyLock::new(|| std::env::var("RUST_LOG").is_ok());

fn format_line(value: &serde_json::Value) -> String {
    if *SHOW_TIME {
        format!("[{}] {value}", chrono::Utc::now().format("%H:%M:%S%.3f"))
    } else {
        value.to_string()
    }
}

/// Print a match line immediately, bypassing any stdout buffering.
fn print_match(mp: &MultiProgress, line: &str) {
    mp.suspend(|| {
        println!("{line}");
        let _ = std::io::stdout().flush();
    });
}

/// Cap on pattern checks in flight within one drain — without it, a drain
/// opens a future per touched edge (tens of thousands on a real file).
/// `pub(crate)` so `pattern::sweep`'s checkpoint sweep can bound its own
/// (potentially much larger, first-run) fan-out against the same limit
/// instead of duplicating the value.
pub(crate) const CHECKS_IN_FLIGHT: usize = 1024;

/// Run checks through a bounded `buffer_unordered`, printing each match as
/// its own check completes. Returns the count printed, in completion order.
async fn run_checks<F>(checks: Vec<F>, mp: &MultiProgress) -> usize
where
    F: Future<Output = Result<Vec<serde_json::Value>, BoxError>>,
{
    // `buffer_unordered` is futures' StreamExt; at module scope its `next`
    // collides with tokio_stream's, so the call below disambiguates.
    use futures::stream::StreamExt as _;
    let mut stream = futures::stream::iter(checks).buffer_unordered(CHECKS_IN_FLIGHT);
    let mut printed = 0usize;
    while let Some(outcome) = futures::StreamExt::next(&mut stream).await {
        for row in outcome.into_iter().flatten() {
            printed += 1;
            print_match(mp, &format_line(&row));
        }
    }
    printed
}

/// Drain `touched_edges`/`touched_vertices`, running the (entry, compiler)
/// checks concurrently through `coalescer` in one shared stream — edge and
/// vertex checks share the same `buffer_unordered` window rather than running
/// as two sequential phases — printing each match as it completes.
async fn drain_and_match(
    db: &Surreal<Any>,
    compilers: &[PatternCompiler],
    touched_edges: &TouchedEdgeMap,
    touched_vertices: &TouchedVertexMap,
    coalescer: &coalesce::Coalescer,
    mp: &MultiProgress,
) -> usize {
    // Either, not a boxed trait object: the two check futures differ in type
    // but share an output, so this unifies them without a heap allocation each.
    use futures::future::Either;

    let edge_entries: Vec<_> = touched_edges.lock().unwrap().drain().collect();
    let vertex_entries: Vec<_> = touched_vertices.lock().unwrap().drain().collect();
    let mut checks =
        Vec::with_capacity((edge_entries.len() + vertex_entries.len()) * compilers.len());

    for ((table, in_id, out_id), before_state) in &edge_entries {
        let trigger = TriggerContext::EdgeTrigger {
            before_state: before_state.clone(),
        };
        for c in compilers {
            checks.push(Either::Left(c.check_edge_with(
                db,
                Some(coalescer),
                table,
                in_id,
                out_id,
                trigger.clone(),
            )));
        }
    }

    for (vertex_id, before_state) in &vertex_entries {
        for c in compilers {
            checks.push(Either::Right(c.check_vertex_with(
                db,
                Some(coalescer),
                vertex_id,
                before_state.clone(),
            )));
        }
    }

    run_checks(checks, mp).await
}

/// Bundles everything a match-run needs to drain touched entries and check
/// them against every compiled pattern. Replaces threading the same 6
/// parameters separately through `run_poller` and the tail drain.
#[derive(Clone)]
struct MatchRun {
    db: Arc<Surreal<Any>>,
    compilers: Arc<Vec<PatternCompiler>>,
    coalescer: coalesce::Coalescer,
    touched_edges: TouchedEdgeMap,
    touched_vertices: TouchedVertexMap,
    mp: MultiProgress,
}

impl MatchRun {
    /// Drain `touched_edges`/`touched_vertices` and check them concurrently,
    /// printing each match as it completes. Returns the count printed.
    async fn drain(&self) -> usize {
        drain_and_match(
            &self.db,
            &self.compilers,
            &self.touched_edges,
            &self.touched_vertices,
            &self.coalescer,
            &self.mp,
        )
        .await
    }
}

/// Unified poller: drains `touched_edges` and `touched_vertices` written during
/// ingestion and runs per-edge / per-vertex pattern matching.
async fn run_poller(
    run: MatchRun,
    stop: Arc<AtomicBool>,
    shutdown: Arc<Notify>,
    printed: Arc<AtomicUsize>,
) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    loop {
        // Wake on the tick or immediately on shutdown — waiting for the next
        // tick to notice `stop` quantized every run to 1s boundaries.
        let should_stop = tokio::select! {
            _ = ticker.tick() => stop.load(Ordering::Relaxed),
            _ = shutdown.notified() => true,
        };

        let n = run.drain().await;
        printed.fetch_add(n, Ordering::Relaxed);

        if should_stop {
            break;
        }
    }
}

fn parse_config(path: &str) -> Config {
    let content = std::fs::read_to_string(path).expect("could not read file");
    let no_comments = content
        .lines()
        .filter_map(|line| {
            let t = line.trim_end();
            if t.trim_start().starts_with('#') {
                return None;
            }
            Some(t.find('#').map_or(t, |p| &t[..p]))
        })
        .collect::<Vec<_>>()
        .join("\n");
    serde_yaml::from_str(&no_comments).expect("Unable to parse config file")
}

/// Run the full pipeline: compile patterns, ingest CSV data, catch up, stream
/// matches. Production entry point — does not enumerate/return the full
/// historical result set (see `run_pipeline_inner`'s `collect` parameter);
/// only the live-streamed + watermark-deduped final report matters here, and
/// `main()` never reads a return value.
async fn run_pipeline(config: &Config, variables: &HashMap<String, String>, db: &Surreal<Any>) {
    run_pipeline_inner(config, variables, db, false).await;
}

/// Same as `run_pipeline`, but also builds and returns the full historical
/// result set (`query_results`) for every compiler — used only by tests that
/// assert on the returned matches. Production code never needs this
/// enumeration (see Task 7, `OPTIMIZATION_PLAN.md`), so it is split out
/// rather than always computed.
#[cfg(test)]
async fn run_pipeline_collecting(
    config: &Config,
    variables: &HashMap<String, String>,
    db: &Surreal<Any>,
) -> Vec<serde_json::Value> {
    run_pipeline_inner(config, variables, db, true).await
}

/// Shared implementation behind `run_pipeline`/`run_pipeline_collecting`.
/// When `collect` is false, skips the final `query_results` enumeration
/// (`historical_ms` in the optimization plan's profiling — 163ms/100k-row
/// `Vec` at 400k rows, entirely discarded by `main()`) and returns an empty
/// `Vec`.
async fn run_pipeline_inner(
    config: &Config,
    variables: &HashMap<String, String>,
    db: &Surreal<Any>,
    collect: bool,
) -> Vec<serde_json::Value> {
    let m = MultiProgress::new();
    let style = ProgressStyle::with_template(
        "[{percent}%] {bar:100} {decimal_bytes:>10}/{decimal_total_bytes:10} {msg}",
    )
    .unwrap()
    .progress_chars("##-");

    let mut compilers_vec = Vec::new();
    for pattern in &config.patterns {
        let compiler = PatternCompiler::new(&pattern.r#match).expect("Unable to compile pattern");
        compiler
            .execute(db)
            .await
            .expect("Unable to execute pattern DDL");
        compilers_vec.push(compiler);
    }
    let compilers = Arc::new(compilers_vec);

    // Read the watermark from the database, not the local clock: it is compared
    // against `created_at`, which the DDL fills with the server's `time::nano()`.
    let run_start: i64 = db
        .query("RETURN time::nano()")
        .await
        .ok()
        .and_then(|mut r| r.take::<Option<i64>>(0).ok().flatten())
        .unwrap_or(i64::MAX);

    // A counter, not a set: nothing per-match is retained for the run.
    let printed = Arc::new(AtomicUsize::new(0));

    // Initial historical sweep, before ingestion starts: catches rows that
    // existed before this run (checkpoint = 0 on a brand-new pattern sweeps
    // everything; a pattern seen before only sweeps what's new since its last
    // checkpoint — see `PatternCompiler::catch_up`). This must run before
    // ingestion so any action edges it creates get created_at >= run_start
    // and aren't re-printed by the watermark-based final report below.
    let catch_ups = futures::future::join_all(compilers.iter().map(|c| c.catch_up(db))).await;
    for result in catch_ups {
        match result {
            Ok(matches) => {
                for row in &matches {
                    print_match(&m, &format_line(row));
                }
                printed.fetch_add(matches.len(), Ordering::Relaxed);
            }
            Err(e) => error!("initial catch_up sweep failed: {e}"),
        }
    }

    // One session clone for the whole run; every other `.clone()` below is
    // then a cheap `Arc` refcount bump instead of a new SDK session.
    let db: Arc<Surreal<Any>> = Arc::new(db.clone());

    let touched_edges: TouchedEdgeMap = Arc::new(Mutex::new(HashMap::new()));
    let touched_vertices: TouchedVertexMap = Arc::new(Mutex::new(HashMap::new()));

    let mut handles = Vec::new();
    // Consecutive sources reading the same file share one CSV reader.
    for sources in config
        .sources
        .chunk_by(|a, b| resolve_path(&a.path, variables) == resolve_path(&b.path, variables))
    {
        let path = resolve_path(&sources[0].path, variables);
        // Skip sources whose path still contains an unresolved variable
        if path.contains('$') {
            eprintln!("Skipping source with unresolved variable path: {path}");
            continue;
        }
        let counter = Arc::new(AtomicUsize::new(sources.len()));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = async_broadcast::broadcast(100);
        let metadata = tokio::fs::metadata(&path)
            .await
            .expect("Unable to read metadata");
        let bar = m
            .add(ProgressBar::new(metadata.len()))
            .with_message(path.rsplit('/').next().unwrap_or("unknown").to_string());
        bar.set_style(style.clone());

        let notify_r = notify.clone();
        handles.push(tokio::spawn(async move {
            scrape_source_data(path, tx, notify_r, bar).await;
        }));

        for source in sources {
            let mut rx = rx.clone();
            let notify_l = notify.clone();
            let counter = counter.clone();
            let source_code = source.format.load.clone();
            let filter = source.format.filter.clone();
            let db = db.clone();
            let touched_edges = touched_edges.clone();
            let touched_vertices = touched_vertices.clone();

            handles.push(tokio::spawn(async move {
                let Ok(mut program) = ingest::CompiledProgram::new(&source_code, filter.as_deref())
                else {
                    error!("failed to compile source code, exiting...");
                    std::process::exit(1);
                };
                if counter.fetch_sub(1, Ordering::SeqCst) == 1 {
                    notify_l.notify_one();
                }

                let mut batcher = writer::Batcher::new(
                    db.clone(),
                    touched_edges.clone(),
                    touched_vertices.clone(),
                );
                while let Ok(msg) = rx.recv().await {
                    match program.resolve(&msg) {
                        Ok(Some(graph_data)) => {
                            batcher.push_record(&graph_data).await;
                        }
                        Ok(None) => {}
                        Err(err) => error!("{err}"),
                    }
                }
                batcher.finish().await;
            }));
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    // `notify_one` stores a permit, so the signal is not lost if the poller
    // happens not to be waiting when shutdown is requested.
    let shutdown = Arc::new(Notify::new());
    // One coalescer for the whole run: cloning shares its background batching
    // task rather than spawning a new one on every drain.
    let coalescer = coalesce::Coalescer::new(db.clone());
    let run = MatchRun {
        db: db.clone(),
        compilers: compilers.clone(),
        coalescer,
        touched_edges: touched_edges.clone(),
        touched_vertices: touched_vertices.clone(),
        mp: m.clone(),
    };
    let poller = tokio::spawn(run_poller(
        run.clone(),
        stop.clone(),
        shutdown.clone(),
        printed.clone(),
    ));

    for h in handles {
        h.await.expect("Task failed");
    }

    // Stop the poller — set the flag, then wake it immediately.
    stop.store(true, Ordering::Relaxed);
    shutdown.notify_one();
    poller.await.expect("Poller failed");

    // Race: ingestion may finish between the poller's last drain and its
    // should_stop check, so drain once more here.
    let tail = run.drain().await;
    printed.fetch_add(tail, Ordering::Relaxed);

    // No catch_up sweep at shutdown (only the initial one above, before
    // ingestion): nothing writes after the tail drain above, so a catch_up
    // run here would always scan zero rows. The tail drain plus the
    // created_at-watermark report below already cover everything a sweep
    // could find.

    // The poller already streamed everything from this run; the final report
    // adds only what existed before it started and isn't already reported.
    let mut any_printed = printed.load(Ordering::Relaxed) > 0;
    let final_reports = futures::future::join_all(
        compilers
            .iter()
            .map(|c| c.query_results_before(&db, Some(run_start), true, Some(&run.coalescer))),
    )
    .await;
    for rows in final_reports {
        for row in rows.unwrap_or_default() {
            print_match(&m, &format_line(&row));
            any_printed = true;
        }
    }
    if !any_printed {
        print_match(&m, "No matches found.");
    }

    // The return value is the full result set, historical rows included —
    // but only bother computing it when a caller (tests) will read it; the
    // production path (`run_pipeline`) discards this, so skip the O(N)
    // enumeration entirely there.
    if !collect {
        return Vec::new();
    }
    let historical = futures::future::join_all(compilers.iter().map(|c| c.query_results(&db))).await;
    let mut results = Vec::new();
    for rows in historical {
        results.extend(rows.unwrap_or_default());
    }
    results
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    if cli.config.is_empty() {
        error!(
            "Error: config parameter is unset and no default config file found (meerkat.y[a]ml)"
        );
        std::process::exit(1);
    }

    let config = parse_config(&cli.config);
    let variables: HashMap<_, _> = cli
        .variable
        .iter()
        .filter_map(|v| {
            v.split_once('=')
                .map(|(k, val)| (format!("${k}"), val.to_string()))
        })
        .collect();

    let db = database::connect_db(
        &cli.db_url,
        &cli.db_ns,
        &cli.db_name,
        cli.db_user.as_deref(),
        cli.db_password.as_deref(),
    )
    .await
    .expect("Unable to connect to database");

    println!("Searching for patterns...\n");
    run_pipeline(&config, &variables, &db).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::testutil::test_db;

    fn write_temp_csv(name: &str, content: &str) -> String {
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, content).unwrap();
        path.to_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn test_end_to_end_csv_to_pattern_match() {
        let csv_path = write_temp_csv(
            "meerkat_e2e_test.csv",
            "\
Entity,Work,tmdbId,movieId,name,role
Person,,123,,Keanu Reeves,
Person,,456,,Morgan Freeman,
Movie,,,789,The Matrix,
Movie,,,790,Gran Torino,
Join,Acting,123,789,,Neo
Join,Directing,123,789,,
Join,Acting,456,789,,Morpheus
Join,Acting,123,790,,Walt
Join,Directing,123,790,,",
        );

        let config: Config = serde_yaml::from_str(
            r#"
sources:
  - type: file
    path: $data
    format:
      filter: msg.Entity == "Person"
      load: |
        .id = record_id!("person", [msg.tmdbId])
        .name = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Movie"
      load: |
        .id = record_id!("movie", [msg.movieId])
        .title = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Join" && msg.Work == "Acting"
      load: |
        .person.id = record_id!("person", [msg.tmdbId])
        .movie.id = record_id!("movie", [msg.movieId])
        + @person->acted_in->@movie

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Join" && msg.Work == "Directing"
      load: |
        .id = record_id!("person", [msg.tmdbId])
        .movie.id = record_id!("movie", [msg.movieId])
        + @->directed->@movie

patterns:
  - match: |-
      /
        m:movie<-acted_in<-p:person->directed->m:movie
        + p->acted_and_directed->m
      / -> m.title as movie, p.name as person
"#,
        )
        .unwrap();

        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        let results = run_pipeline_collecting(&config, &variables, &db).await;

        let _ = std::fs::remove_file(&csv_path);

        // Keanu (123) acted + directed both movies. Morgan (456) only acted.
        assert_eq!(
            results.len(),
            2,
            "Keanu acted+directed 2 movies, Morgan did not direct any"
        );

        let movies: Vec<&str> = results
            .iter()
            .map(|r| r["movie"].as_str().unwrap())
            .collect();
        assert!(movies.contains(&"The Matrix"));
        assert!(movies.contains(&"Gran Torino"));

        for row in &results {
            assert_eq!(row["person"], "Keanu Reeves");
        }
    }

    /// E2E: vertex filter — only sensors with is_primary=true should match.
    /// Two sensors both monitor AND alert on the same zone, but only the
    /// primary sensor should produce a "full_coverage" action edge.
    #[tokio::test]
    async fn test_e2e_vertex_filter() {
        let csv_path = write_temp_csv(
            "meerkat_e2e_vertex_filter.csv",
            "\
Entity,Role,sensorId,zoneId,name,is_primary
Sensor,,1,,Thermostat-A,true
Sensor,,2,,Thermostat-B,false
Zone,,,100,Server Room,
Link,Monitors,1,100,,
Link,Alerts,1,100,,
Link,Monitors,2,100,,
Link,Alerts,2,100,,",
        );

        let config: Config = serde_yaml::from_str(
            r#"
sources:
  - type: file
    path: $data
    format:
      filter: msg.Entity == "Sensor"
      load: |
        .id = record_id!("sensor", [msg.sensorId])
        .name = msg.name
        .is_primary = msg.is_primary
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Zone"
      load: |
        .id = record_id!("zone", [msg.zoneId])
        .label = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Monitors"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->monitors->@zone

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Alerts"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->alerts_on->@zone

patterns:
  - match: |-
      /
        z:zone<-monitors<-s:sensor[WHERE is_primary == true]->alerts_on->z:zone
        + s->full_coverage->z
      / -> z.label as zone, s.name as sensor
"#,
        )
        .unwrap();

        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        let results = run_pipeline_collecting(&config, &variables, &db).await;
        let _ = std::fs::remove_file(&csv_path);

        // Only Thermostat-A (is_primary=true) should match
        assert_eq!(
            results.len(),
            1,
            "Only the primary sensor should match the vertex filter"
        );
        assert_eq!(results[0]["sensor"], "Thermostat-A");
        assert_eq!(results[0]["zone"], "Server Room");
    }

    /// E2E: edge filter — only alert edges with severity='critical' should
    /// produce matches. Two sensors alert on two zones with different
    /// severities; only the critical one triggers the pattern.
    #[tokio::test]
    async fn test_e2e_edge_filter() {
        let csv_path = write_temp_csv(
            "meerkat_e2e_edge_filter.csv",
            "\
Entity,Role,sensorId,zoneId,name,severity
Sensor,,1,,Thermostat-A,
Sensor,,2,,Thermostat-B,
Zone,,,100,Server Room,
Zone,,,200,Lab,
Link,Monitors,1,100,,
Link,Alerts,1,100,,critical
Link,Monitors,2,200,,
Link,Alerts,2,200,,warning",
        );

        let config: Config = serde_yaml::from_str(
            r#"
sources:
  - type: file
    path: $data
    format:
      filter: msg.Entity == "Sensor"
      load: |
        .id = record_id!("sensor", [msg.sensorId])
        .name = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Zone"
      load: |
        .id = record_id!("zone", [msg.zoneId])
        .label = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Monitors"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->monitors->@zone

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Alerts"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        .alerts_on.id = record_id!("alerts_on", [msg.sensorId, msg.zoneId])
        .alerts_on.severity = msg.severity
        + @sensor->@alerts_on->@zone

patterns:
  - match: |-
      /
        z:zone<-alerts_on[WHERE severity = 'critical']<-s:sensor->monitors->z:zone
        + s->critical_coverage->z
      / -> z.label as zone, s.name as sensor
"#,
        )
        .unwrap();

        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        let results = run_pipeline_collecting(&config, &variables, &db).await;
        let _ = std::fs::remove_file(&csv_path);

        // Only Thermostat-A's critical alert on Server Room should match
        assert_eq!(
            results.len(),
            1,
            "Only the critical-severity alert edge should match"
        );
        assert_eq!(results[0]["sensor"], "Thermostat-A");
        assert_eq!(results[0]["zone"], "Server Room");
    }

    /// E2E: vertex-only pattern with bare edges — the vertex-only line
    /// defines alias+filter, and bare edges reference those aliases.
    #[tokio::test]
    async fn test_e2e_bare_edge_with_vertex_only_line() {
        let csv_path = write_temp_csv(
            "meerkat_e2e_bare_edge.csv",
            "\
Entity,Role,sensorId,zoneId,name,is_primary
Sensor,,1,,Thermostat-A,true
Sensor,,2,,Thermostat-B,false
Zone,,,100,Server Room,
Link,Monitors,1,100,,
Link,Alerts,1,100,,
Link,Monitors,2,100,,
Link,Alerts,2,100,,",
        );

        let config: Config = serde_yaml::from_str(
            r#"
sources:
  - type: file
    path: $data
    format:
      filter: msg.Entity == "Sensor"
      load: |
        .id = record_id!("sensor", [msg.sensorId])
        .name = msg.name
        .is_primary = msg.is_primary
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Zone"
      load: |
        .id = record_id!("zone", [msg.zoneId])
        .label = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Monitors"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->monitors->@zone

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Alerts"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->alerts_on->@zone

patterns:
  - match: |-
      /
        s:sensor[WHERE is_primary == true]
        z:zone
        z<-monitors<-s
        s->alerts_on->z
        + s->full_coverage->z
      / -> z.label as zone, s.name as sensor
"#,
        )
        .unwrap();

        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        let results = run_pipeline_collecting(&config, &variables, &db).await;
        let _ = std::fs::remove_file(&csv_path);

        // Only Thermostat-A (is_primary) should match via bare-edge + vertex-only syntax
        assert_eq!(
            results.len(),
            1,
            "Only the primary sensor should match the bare-edge pattern"
        );
        assert_eq!(results[0]["sensor"], "Thermostat-A");
        assert_eq!(results[0]["zone"], "Server Room");
    }

    /// E2E: standalone vertex-only pattern — no edges, just matching zones
    /// that are flagged as restricted.
    #[tokio::test]
    async fn test_e2e_standalone_vertex_only_pattern() {
        let csv_path = write_temp_csv(
            "meerkat_e2e_vertex_only.csv",
            "\
Entity,zoneId,label,is_restricted
Zone,100,Server Room,true
Zone,200,Lobby,false
Zone,300,Lab,true",
        );

        let config: Config = serde_yaml::from_str(
            r#"
sources:
  - type: file
    path: $data
    format:
      filter: msg.Entity == "Zone"
      load: |
        .id = record_id!("zone", [msg.zoneId])
        .label = msg.label
        .is_restricted = msg.is_restricted
        + @

patterns:
  - match: |-
      /
        z:zone[WHERE is_restricted == true]
      / -> z.label as label
"#,
        )
        .unwrap();

        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        let results = run_pipeline_collecting(&config, &variables, &db).await;
        let _ = std::fs::remove_file(&csv_path);

        // Server Room and Lab are restricted; Lobby is not
        assert_eq!(
            results.len(),
            2,
            "Two zones should match is_restricted filter"
        );
        let labels: Vec<&str> = results.iter().filter_map(|r| r["label"].as_str()).collect();
        assert!(labels.contains(&"Server Room"));
        assert!(labels.contains(&"Lab"));
    }

    /// Deterministic backfill benchmark. Not run by default.
    ///
    /// Run with:
    ///   cargo test --release bench_backfill -- --ignored --nocapture
    ///
    /// Env overrides:
    ///   MEERKAT_BENCH_ROWS=50000     synthetic row count (default 20000)
    ///   MEERKAT_BENCH_CSV=/path.csv  use a real CSV instead of the synthetic one
    #[tokio::test]
    #[ignore]
    async fn bench_backfill() {
        let rows: usize = std::env::var("MEERKAT_BENCH_ROWS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(20_000);

        let (csv_path, generated) = match std::env::var("MEERKAT_BENCH_CSV") {
            Ok(p) => (p, false),
            Err(_) => (
                write_temp_csv("meerkat_bench.csv", &synthetic_csv(rows)),
                true,
            ),
        };

        let mut config = preloaded_db_config();
        // Isolates ingest cost from matching cost: with no patterns the
        // pipeline still reads, transforms, and writes everything, but the
        // poller has nothing to check.
        if std::env::var("MEERKAT_BENCH_NO_PATTERNS").is_ok() {
            config.patterns.clear();
        }
        // Isolates per-source VRL cost: every CSV row is broadcast to every
        // source, so if wall time scales with source count, VRL dominates.
        if let Ok(n) = std::env::var("MEERKAT_BENCH_SOURCES") {
            let n: usize = n.parse().unwrap_or(config.sources.len());
            config.sources.truncate(n);
        }
        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        metrics::reset();
        let start = std::time::Instant::now();
        let results = run_pipeline_collecting(&config, &variables, &db).await;
        let wall_ms = start.elapsed().as_millis();
        let round_trips = metrics::query_count();
        let writes = metrics::write_count();
        let match_rt = round_trips - writes;

        if generated {
            let _ = std::fs::remove_file(&csv_path);
        }

        println!(
            "BENCH round_trips={round_trips} writes={writes} matches_rt={match_rt} \
wall_ms={wall_ms} rows={rows} matches={}",
            results.len()
        );
    }

    /// Build a synthetic sensor/zone CSV matching `preloaded_db_config()`.
    /// Each group of 4 rows defines one sensor, one zone, and the two edges
    /// that complete the pattern, so match count scales linearly with `rows`.
    fn synthetic_csv(rows: usize) -> String {
        let mut s = String::from("Entity,Role,sensorId,zoneId,name\n");
        for i in 0..rows / 4 {
            s += &format!(
                "Sensor,,{i},,Sensor-{i}\nZone,,,{i},Zone-{i}\nLink,Monitors,{i},{i},\nLink,Alerts,{i},{i},\n"
            );
        }
        s
    }

    /// Helper to count records in a SurrealDB table.
    async fn count_results(db: &Surreal<Any>, table: &str) -> usize {
        let Ok(mut result) = db
            .query(format!("SELECT count() as c FROM {table} GROUP ALL"))
            .await
        else {
            return 0;
        };
        let row: Option<serde_json::Value> = result.take(0).unwrap_or(None);
        row.and_then(|v| v["c"].as_u64()).unwrap_or(0) as usize
    }

    /// Returns the shared YAML config for the pre-loaded DB tests.
    /// Both tests use the same sensor/zone monitoring pattern so the
    /// checkpoint key (pattern_hash) is identical across runs.
    fn preloaded_db_config() -> Config {
        serde_yaml::from_str(
            r#"
sources:
  - type: file
    path: $data
    format:
      filter: msg.Entity == "Sensor"
      load: |
        .id = record_id!("sensor", [msg.sensorId])
        .name = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Zone"
      load: |
        .id = record_id!("zone", [msg.zoneId])
        .label = msg.name
        + @

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Monitors"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->monitors->@zone

  - type: file
    path: $data
    format:
      filter: msg.Entity == "Link" && msg.Role == "Alerts"
      load: |
        .sensor.id = record_id!("sensor", [msg.sensorId])
        .zone.id = record_id!("zone", [msg.zoneId])
        + @sensor->alerts_on->@zone

patterns:
  - match: |-
      /
        z:zone<-monitors<-s:sensor->alerts_on->z:zone
        + s->full_coverage->z
      / -> z.label as zone, s.name as sensor
"#,
        )
        .unwrap()
    }

    /// E2E: the database is pre-loaded from a prior pipeline run.
    /// A second run ingests a CSV that partially overlaps with the
    /// existing data and adds some new sensors/zones.
    ///
    /// - Sensor-1 ↔ Zone-100: already loaded → no new action edge
    /// - Sensor-3 ↔ Zone-100: brand-new sensor, both edges → 1 new match
    /// - Sensor-4 → Zone-300: only monitors, no alerts → incomplete, no match
    ///
    /// The action table should grow from 2 → 3 (not 4, not 2).
    #[tokio::test]
    async fn test_e2e_preloaded_db_new_data_partial_matches() {
        let csv_run1 = write_temp_csv(
            "meerkat_e2e_preload_run1.csv",
            "\
Entity,Role,sensorId,zoneId,name
Sensor,,1,,Thermostat-A
Sensor,,2,,Hygrometer-B
Zone,,,100,Server Room
Zone,,,200,Lab
Link,Monitors,1,100,
Link,Alerts,1,100,
Link,Monitors,2,200,
Link,Alerts,2,200,",
        );

        let csv_run2 = write_temp_csv(
            "meerkat_e2e_preload_run2.csv",
            "\
Entity,Role,sensorId,zoneId,name
Sensor,,1,,Thermostat-A
Sensor,,3,,Barometer-C
Sensor,,4,,CO2-Probe-D
Zone,,,100,Server Room
Zone,,,300,Warehouse
Link,Monitors,1,100,
Link,Alerts,1,100,
Link,Monitors,3,100,
Link,Alerts,3,100,
Link,Monitors,4,300,",
        );

        let config = preloaded_db_config();
        let db = test_db().await;

        // ── Run 1: initial load ──
        let vars1 = HashMap::from([("$data".to_string(), csv_run1.clone())]);
        let results1 = run_pipeline_collecting(&config, &vars1, &db).await;
        let _ = std::fs::remove_file(&csv_run1);

        assert_eq!(
            results1.len(),
            2,
            "Run 1: Sensor-1/Zone-100 and Sensor-2/Zone-200 should match"
        );
        assert_eq!(
            count_results(&db, "full_coverage").await,
            2,
            "Run 1: 2 action edges in full_coverage"
        );

        // ── Run 2: partial overlap + new data ──
        let vars2 = HashMap::from([("$data".to_string(), csv_run2.clone())]);
        let results2 = run_pipeline_collecting(&config, &vars2, &db).await;
        let _ = std::fs::remove_file(&csv_run2);

        let count = count_results(&db, "full_coverage").await;
        assert_eq!(
            count, 3,
            "Run 2: 2 old + 1 new (Barometer-C) = 3 action edges, got {count}"
        );

        // query_results returns ALL action edges (old + new)
        assert_eq!(
            results2.len(),
            3,
            "Run 2: query_results should return all 3 matches"
        );

        let sensors: Vec<&str> = results2
            .iter()
            .filter_map(|r| r["sensor"].as_str())
            .collect();
        assert!(
            sensors.contains(&"Barometer-C"),
            "New sensor Barometer-C should appear in results"
        );
        assert!(
            !sensors.contains(&"CO2-Probe-D"),
            "Incomplete sensor CO2-Probe-D (monitors only) must not appear"
        );
    }

    /// E2E: the database is pre-loaded from a prior pipeline run,
    /// then the exact same CSV is re-ingested. Because every vertex
    /// and edge already exists with unchanged content, no new pattern
    /// matches should be created — the action table count must stay
    /// the same.
    #[tokio::test]
    async fn test_e2e_preloaded_db_same_data_no_new_matches() {
        let csv = write_temp_csv(
            "meerkat_e2e_same_data.csv",
            "\
Entity,Role,sensorId,zoneId,name
Sensor,,1,,Thermostat-A
Sensor,,2,,Hygrometer-B
Zone,,,100,Server Room
Zone,,,200,Lab
Link,Monitors,1,100,
Link,Alerts,1,100,
Link,Monitors,2,200,
Link,Alerts,2,200,",
        );

        let config = preloaded_db_config();
        let db = test_db().await;
        let vars = HashMap::from([("$data".to_string(), csv.clone())]);

        // ── Run 1: initial load ──
        let results1 = run_pipeline_collecting(&config, &vars, &db).await;

        let count_after_run1 = count_results(&db, "full_coverage").await;
        assert_eq!(count_after_run1, 2, "Run 1: 2 matches expected");

        // ── Run 2: exact same CSV ──
        let results2 = run_pipeline_collecting(&config, &vars, &db).await;
        let _ = std::fs::remove_file(&csv);

        let count_after_run2 = count_results(&db, "full_coverage").await;
        assert_eq!(
            count_after_run2, count_after_run1,
            "Re-ingesting identical data must not create new action edges"
        );
        assert_eq!(
            results2.len(),
            results1.len(),
            "query_results should return the same rows on re-ingestion"
        );
    }

}
