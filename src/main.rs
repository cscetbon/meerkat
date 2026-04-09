use crate::prelude::*;
#[macro_use]
extern crate pest_derive;
use crate::utils::get_node_id;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use itertools::Itertools;
use pattern::compiler::PatternCompiler;
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::io::Write;
use std::time::Duration;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::opt::Resource;
use surrealdb::types::ToSql;
use tokio::sync::Notify;
use tokio_retry::Retry;
use tokio_retry::strategy::{ExponentialBackoff, jitter};
use tokio_stream::StreamExt;
use tracing::{debug, error};

mod cli;
mod database;
mod graph;
mod ingest;
mod pattern;
mod prelude;
mod utils;

async fn scrape_source_data(
    path: String,
    tx: async_broadcast::Sender<serde_json::Value>,
    notify: Arc<Notify>,
    bar: ProgressBar,
) {
    notify.notified().await;
    let file = tokio::fs::File::open(&path).await.expect("Unable to open file");
    let mut rdr = csv_async::AsyncReader::from_reader(tokio::io::BufReader::new(file));
    let headers = rdr.headers().await.expect("Unable to read headers").clone();
    bar.set_position(headers.position().unwrap().byte());

    let mut records = rdr.into_records();
    let mut row_index: u64 = 0;
    while let Some(record) = records.next().await {
        let record = record.expect("Unable to read record");
        let byte_offset = record.position().map(|p| p.byte()).unwrap_or(0);

        let mut json_map: serde_json::Map<String, serde_json::Value> = headers
            .iter()
            .zip(record.iter())
            .map(|(k, v)| {
                let value = serde_json::from_str(v)
                    .unwrap_or_else(|_| serde_json::Value::String(v.to_string()));
                (k.to_string(), value)
            })
            .collect();

        json_map.insert("_meerkat_meta".to_string(), serde_json::json!({
            "source": path,
            "csv": { "row_index": row_index, "byte_offset": byte_offset },
        }));

        bar.set_position(byte_offset);
        row_index = row_index.saturating_add(1);

        let json = serde_json::Value::Object(json_map);
        if tx.broadcast(json.clone()).await.is_err() {
            let mut backoff = 1u64;
            while tx.try_broadcast(json.clone()).is_err() {
                error!("Failed to broadcast from {path}");
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(64);
            }
        }
    }
}

fn synthetic_timestamp(content: &serde_json::Value) -> chrono::DateTime<chrono::Utc> {
    let base: chrono::DateTime<chrono::Utc> =
        chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z").unwrap().into();
    let meta = content.get("_meerkat_meta");
    let source = meta.and_then(|m| m.get("source")).and_then(|v| v.as_str()).unwrap_or("");

    // FNV-1a 64-bit hash for a per-file time offset
    let hash = source.bytes().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ b as u64).wrapping_mul(0x100000001b3)
    });

    let csv = meta.and_then(|m| m.get("csv"));
    let row_millis = csv
        .and_then(|c| c.get("byte_offset").or_else(|| c.get("row_index")))
        .and_then(|v| v.as_u64())
        .unwrap_or(0) % 86_400_000;

    base + chrono::Duration::seconds((hash % 86_400) as i64)
        + chrono::Duration::milliseconds(row_millis as i64)
}

/// Ensures `content` has a normalized RFC3339 `timestamp` field.
fn handle_timestamp(content: &mut serde_json::Value) {
    let fallback = synthetic_timestamp(content);
    if let serde_json::Value::Object(ref mut map) = *content {
        let parsed = match map.get("timestamp") {
            Some(serde_json::Value::String(s)) => chrono::DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.with_timezone(&chrono::Utc)),
            Some(serde_json::Value::Number(n)) => n
                .as_i64()
                .and_then(|t| chrono::DateTime::from_timestamp(t, 0)),
            _ => None,
        };
        map.insert("timestamp".to_string(), parsed.unwrap_or(fallback).to_rfc3339().into());
    }
}

async fn upsert_vertex(vertex: &serde_json::Value, db: &Surreal<Any>) {
    let vertex_id = get_node_id(vertex, "id");
    let mut content = vertex["content"].clone();
    handle_timestamp(&mut content);

    let strategy = ExponentialBackoff::from_millis(500)
        .max_delay(Duration::from_secs(64))
        .map(jitter)
        .take(10);

    if let Err(err) = Retry::spawn(strategy, || async {
        db.upsert(Resource::from(&vertex_id)).merge(content.clone()).await
    }).await {
        error!("Failed to upsert vertex '{}': {}", vertex_id.to_sql(), err);
    }
}

async fn process_graph(graph_data: &serde_json::Value, db: &Surreal<Any>) {
    for vertex in graph_data["vertices"].as_array().into_iter().flatten() {
        upsert_vertex(vertex, db).await;
    }
    for edge in graph_data["edges"].as_array().into_iter().flatten() {
        let from = get_node_id(edge, "from").to_sql();
        let to = get_node_id(edge, "to").to_sql();
        let id = get_node_id(&edge["content"], "id").to_sql();
        let direction = edge["direction"].as_str().unwrap();
        let mut content = edge["content"].clone();
        handle_timestamp(&mut content);
        if let Some(m) = content.as_object_mut() { m.remove("id"); }
        let relation = format!("{from}{direction}{id}{direction}{to}");
        if let Err(err) = db.query(format!("RELATE {relation} CONTENT {content}")).await {
            error!("Failed to create edge {relation}: {err}");
        }
    }
}

fn resolve_path(path: &str, variables: &HashMap<String, String>) -> String {
    let p = variables.get(path).cloned().unwrap_or_else(|| path.to_string());
    match p.strip_prefix('~') {
        Some(rest) => {
            let suffix = rest.to_string();
            dirs::home_dir().map_or(p, |h| format!("{}{suffix}", h.display()))
        }
        None => p,
    }
}

fn format_line(value: &serde_json::Value, show_time: bool) -> String {
    if show_time {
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

/// A new edge detected via CHANGEFEED.
struct NewEdge {
    table: String,
    in_id: String,
    out_id: String,
}

/// Polls CHANGEFEED for a table, advances versionstamp. Returns new edge records.
async fn poll_changefeed(db: &Surreal<Any>, table: &str, vs: &mut u64) -> Vec<NewEdge> {
    let Ok(mut result) = db.query(format!(
        "SHOW CHANGES FOR TABLE {table} SINCE {vs}"
    )).await else { return vec![] };

    let rows: Vec<serde_json::Value> = result.take(0).unwrap_or_default();
    let mut edges = Vec::new();
    for row in &rows {
        if let Some(v) = row["versionstamp"].as_u64() { *vs = v + 1; }
        for change in row["changes"].as_array().into_iter().flatten() {
            let Some(obj) = change.get("update").and_then(|r| r.as_object()) else { continue };
            if let (Some(in_val), Some(out_val)) = (obj.get("in").and_then(|v| v.as_str()), obj.get("out").and_then(|v| v.as_str())) {
                edges.push(NewEdge {
                    table: table.to_string(),
                    in_id: in_val.to_string(),
                    out_id: out_val.to_string(),
                });
            }
        }
    }
    edges
}

/// Unified poller: monitors input edge CHANGEFEEDs for pattern matching,
/// and output table CHANGEFEEDs for streaming results to stdout.
async fn run_poller(
    db: Surreal<Any>,
    compilers: Arc<Vec<PatternCompiler>>,
    stop: Arc<AtomicBool>,
    match_count: Arc<AtomicUsize>,
    mp: MultiProgress,
    show_time: bool,
) {
    let input_tables: Vec<String> = {
        let mut tables: Vec<String> = compilers.iter().flat_map(|c| c.input_edge_tables()).collect();
        tables.sort();
        tables.dedup();
        tables
    };

    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    let mut input_vs = vec![0u64; input_tables.len()];

    loop {
        ticker.tick().await;
        if stop.load(Ordering::Relaxed) { break; }

        // Detect new input edges → per-edge pattern matching → print immediately
        let mut new_edges = Vec::new();
        for (i, table) in input_tables.iter().enumerate() {
            new_edges.extend(poll_changefeed(&db, table, &mut input_vs[i]).await);
        }
        if !new_edges.is_empty() {
            debug!("{} new edges detected, running pattern matching...", new_edges.len());
            for edge in &new_edges {
                for c in compilers.iter() {
                    if let Ok(matches) = c.check_edge(&db, &edge.table, &edge.in_id, &edge.out_id).await {
                        for row in &matches {
                            print_match(&mp, &format_line(row, show_time));
                            match_count.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }
    }
}

fn parse_config(path: &str) -> Config {
    let content = std::fs::read_to_string(path).expect("could not read file");
    let no_comments = content.lines()
        .filter_map(|line| {
            let t = line.trim_end();
            if t.trim_start().starts_with('#') { return None; }
            Some(t.find('#').map_or(t, |p| &t[..p]))
        })
        .collect::<Vec<_>>()
        .join("\n");
    serde_yaml::from_str(&no_comments).expect("Unable to parse config file")
}

/// Run the full pipeline: compile patterns, ingest CSV data, catch up, return results.
async fn run_pipeline(
    config: &Config,
    variables: &HashMap<String, String>,
    db: &Surreal<Any>,
) -> Vec<serde_json::Value> {
    let m = MultiProgress::new();
    let style = ProgressStyle::with_template(
        "[{percent}%] {bar:100} {decimal_bytes:>10}/{decimal_total_bytes:10} {msg}",
    ).unwrap().progress_chars("##-");
    let show_time = std::env::var("RUST_LOG").is_ok();

    let mut compilers_vec = Vec::new();
    for pattern in &config.patterns {
        let compiler = PatternCompiler::new(&pattern.r#match).expect("Unable to compile pattern");
        compiler.execute(db).await.expect("Unable to execute pattern DDL");
        compilers_vec.push(compiler);
    }
    let compilers = Arc::new(compilers_vec);

    let mut handles = Vec::new();
    for (path, group) in &config.sources.iter().chunk_by(|s| resolve_path(&s.path, variables)) {
        let sources: Vec<_> = group.collect();
        let counter = Arc::new(AtomicUsize::new(sources.len()));
        let notify = Arc::new(Notify::new());
        let (tx, rx) = async_broadcast::broadcast(100);
        let metadata = tokio::fs::metadata(&path).await.expect("Unable to read metadata");
        let bar = m.add(ProgressBar::new(metadata.len()))
            .with_message(path.rsplit('/').next().unwrap_or("unknown").to_string());
        bar.set_style(style.clone());

        let notify_r = notify.clone();
        handles.push(tokio::spawn(async move {
            scrape_source_data(path, tx, notify_r, bar).await;
        }));

        for source in sources {
            let rx = rx.clone();
            let notify_l = notify.clone();
            let counter = counter.clone();
            let source_code = source.format.load.clone();
            let filter = source.format.filter.clone();
            let db = db.clone();

            handles.push(tokio::spawn(async move {
                let mut program = match ingest::CompiledProgram::new(&source_code, filter.as_deref()) {
                    Ok(p) => p,
                    Err(_) => { error!("failed to compile source code, exiting..."); std::process::exit(1); }
                };
                if counter.fetch_sub(1, Ordering::SeqCst) == 1 { notify_l.notify_one(); }

                let mut rx = rx;
                while let Ok(msg) = rx.recv().await {
                    match program.resolve(serde_json::json!({ "msg": msg })) {
                        Ok(resolved) => if let Some(graph_data) = resolved.get("_meerkat_") {
                            process_graph(graph_data, &db).await;
                        },
                        Err(err) => error!("{err}"),
                    }
                }
            }));
        }
    }

    let has_actions = compilers.iter().any(|c| !c.action_tables().is_empty());
    let match_count = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));

    let poller = if has_actions {
        let (db, cs, stp, mc, mp) = (db.clone(), compilers.clone(), stop.clone(), match_count.clone(), m.clone());
        Some(tokio::spawn(run_poller(db, cs, stp, mc, mp, show_time)))
    } else {
        None
    };

    for h in handles { h.await.expect("Task failed"); }

    // Stop the poller
    stop.store(true, Ordering::Relaxed);
    if let Some(p) = poller { p.await.expect("Poller failed"); }

    // Final sweep: catch_up creates any action edges the poller missed
    for c in compilers.iter() {
        c.catch_up(db).await.expect("Match check failed");
    }

    // Collect all results and print any not already shown by the poller
    let already = match_count.load(Ordering::Relaxed);
    let mut results = Vec::new();
    for c in compilers.iter() {
        results.extend(c.query_results(db).await.unwrap_or_default());
    }
    for row in results.iter().skip(already) {
        print_match(&m, &format_line(row, show_time));
    }
    if results.is_empty() && already == 0 {
        print_match(&m, "No matches found.");
    }

    results
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    if cli.config.is_empty() {
        error!("Error: config parameter is unset and no default config file found (meerkat.y[a]ml)");
        std::process::exit(1);
    }

    let config = parse_config(&cli.config);
    let variables: HashMap<_, _> = cli.variable.iter()
        .filter_map(|v| v.split_once('=').map(|(k, val)| (format!("${k}"), val.to_string())))
        .collect();

    let db = database::Database::new(
        &cli.db_url, cli.db_ns, cli.db_name, cli.db_user, cli.db_password,
    ).await.expect("Unable to connect to database").client;

    println!("Searching for patterns...\n");
    run_pipeline(&config, &variables, &db).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn test_db() -> Surreal<Any> {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();
        db
    }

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

        let config: Config = serde_yaml::from_str(r#"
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
"#).unwrap();

        let variables = HashMap::from([("$data".to_string(), csv_path.clone())]);
        let db = test_db().await;

        let results = run_pipeline(&config, &variables, &db).await;

        let _ = std::fs::remove_file(&csv_path);

        // Keanu (123) acted + directed both movies. Morgan (456) only acted.
        assert_eq!(results.len(), 2, "Keanu acted+directed 2 movies, Morgan did not direct any");

        let movies: Vec<&str> = results.iter().map(|r| r["movie"].as_str().unwrap()).collect();
        assert!(movies.contains(&"The Matrix"));
        assert!(movies.contains(&"Gran Torino"));

        for row in &results {
            assert_eq!(row["person"], "Keanu Reeves");
        }
    }
}
