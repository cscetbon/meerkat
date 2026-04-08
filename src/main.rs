use crate::prelude::*;
#[macro_use]
extern crate pest_derive;
use crate::utils::get_node_id;
use chrono::TimeZone;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use itertools::Itertools;
use pattern::compiler::PatternCompiler;
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::opt::Resource;
use surrealdb::types::ToSql;
use tokio::sync::Notify;
use tokio_retry::Retry;
use tokio_retry::strategy::{ExponentialBackoff, jitter};
use tokio_stream::StreamExt;
use tracing::error;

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

    let file = tokio::fs::File::open(&path)
        .await
        .expect("Unable to open file");

    let reader = tokio::io::BufReader::new(file);
    let mut rdr = csv_async::AsyncReader::from_reader(reader);
    let headers = rdr.headers().await.expect("Unable to read headers").clone();

    bar.set_position(headers.position().unwrap().byte());
    let mut records = rdr.into_records();
    let mut row_index: u64 = 0;

    while let Some(record) = records.next().await {
        let record = record.expect("Unable to read record");
        let byte_offset: u64 = record.position().map(|p| p.byte()).unwrap_or(0) as u64;

        let mut json_map: serde_json::Map<String, serde_json::Value> = headers
            .iter()
            .zip(record.iter())
            .map(|(k, v)| {
                let value = serde_json::from_str(v)
                    .unwrap_or_else(|_| serde_json::Value::String(v.to_string()));
                (k.to_string(), value)
            })
            .collect();

        json_map.insert(
            "_meerkat_meta".to_string(),
            serde_json::json!({
                "source": path,
                "csv": {
                    "row_index": row_index,
                    "byte_offset": byte_offset,
                }
            }),
        );

        let json: serde_json::Value = json_map.into();

        bar.set_position(record.position().unwrap().byte());
        row_index = row_index.saturating_add(1);

        if tx.broadcast(json.clone()).await.is_err() {
            let mut backoff = 1;
            while tx.try_broadcast(json.clone()).is_err() {
                error!("Failed to broadcast from {}", path);
                tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(64);
            }
        }
    }
}

/// Ensures `content` has a normalized RFC3339 `timestamp` field.
/// Falls back to a deterministic synthetic timestamp derived from `_meerkat_meta`.
fn handle_timestamp(content: &mut serde_json::Value) {
    fn synthetic_timestamp(content: &serde_json::Value) -> chrono::DateTime<chrono::Utc> {
        let base = chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let meta = content.get("_meerkat_meta");

        let source = meta
            .and_then(|m| m.get("source"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown_source");

        // FNV-1a 64-bit hash of source path for per-file offset
        let mut hash: u64 = 0xcbf29ce484222325;
        for b in source.as_bytes() {
            hash ^= *b as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        let source_offset = chrono::Duration::seconds((hash % 86_400) as i64);

        let csv = meta.and_then(|m| m.get("csv"));
        let row_millis = csv
            .and_then(|c| c.get("byte_offset"))
            .or_else(|| csv.and_then(|c| c.get("row_index")))
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
            % 86_400_000;
        let row_offset = chrono::Duration::milliseconds(row_millis as i64);

        base + source_offset + row_offset
    }

    // Compute fallback before taking mutable borrow of content
    let fallback = synthetic_timestamp(content);

    if let serde_json::Value::Object(ref mut map) = *content {
        let parsed: Option<chrono::DateTime<chrono::Utc>> = match map.get("timestamp") {
            Some(serde_json::Value::String(s)) => chrono::DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.with_timezone(&chrono::Utc)),
            Some(serde_json::Value::Number(n)) => n
                .as_i64()
                .and_then(|t| chrono::Utc.timestamp_opt(t, 0).single()),
            _ => None,
        };
        map.insert(
            "timestamp".to_string(),
            parsed.unwrap_or(fallback).to_rfc3339().into(),
        );
    }
}

async fn upsert_vertex(vertex: &serde_json::Value, db: &Surreal<Any>) {
    let vertex_id = get_node_id(vertex, "id");
    let mut content = vertex.get("content").unwrap().clone();
    handle_timestamp(&mut content);

    let retry_strategy = ExponentialBackoff::from_millis(500)
        .max_delay(std::time::Duration::from_secs(64))
        .map(jitter)
        .take(10);

    let result = Retry::spawn(retry_strategy, || async {
        db.upsert(Resource::from(&vertex_id))
            .merge(content.clone())
            .await
    })
    .await;

    if let Err(err) = result {
        error!("Failed to upsert vertex '{}': {}", vertex_id.to_sql(), err);
    }
}

async fn process_vertices(graph_data: &serde_json::Value, db: &Surreal<Any>) {
    if let Some(vertices) = graph_data.get("vertices") {
        let vertices = vertices.as_array().unwrap();
        for vertex in vertices {
            upsert_vertex(vertex, db).await;
        }
    }
}

async fn process_edges(graph_data: &serde_json::Value, db: &Surreal<Any>) {
    if let Some(edges) = graph_data.get("edges") {
        for edge in edges.as_array().unwrap() {
            let from = get_node_id(edge, "from");
            let to = get_node_id(edge, "to");
            let id = get_node_id(edge.get("content").unwrap(), "id");
            let direction = edge.get("direction").unwrap().as_str().unwrap();
            let mut content = edge.get("content").unwrap().clone();
            handle_timestamp(&mut content);
            if let serde_json::Value::Object(ref mut map) = content {
                map.remove("id");
            }
            let (from, to, id) = (from.to_sql(), to.to_sql(), id.to_sql());
            let relation = format!("{from}{direction}{id}{direction}{to}");
            let query = format!("RELATE {relation} CONTENT {content}");

            if let Err(err) = db.query(&query).await {
                error!("Failed to create edge {relation}: {err}");
            }
        }
    }
}

fn resolve_path(path: &str, variables: &HashMap<String, String>) -> String {
    let mut resolved_path = path.to_string();
    if let Some(value) = variables.get(&resolved_path) {
        resolved_path = value.clone();
    }
    if resolved_path.starts_with("~") {
        if let Some(home_dir) = dirs::home_dir() {
            resolved_path = resolved_path.replacen("~", home_dir.to_str().unwrap(), 1);
        }
    }
    resolved_path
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
    )
    .unwrap()
    .progress_chars("##-");

    let mut compilers = Vec::new();
    for pattern in &config.patterns {
        let compiler = PatternCompiler::new(&pattern.r#match).expect("Unable to compile pattern");
        compiler
            .execute(db)
            .await
            .expect("Unable to execute pattern DDL");
        compilers.push(compiler);
    }

    let mut handles = Vec::new();

    for (path, group) in &config
        .sources
        .iter()
        .chunk_by(|source| resolve_path(&source.path, variables))
    {
        let sources: Vec<_> = group.collect();
        let counter = Arc::new(AtomicUsize::new(sources.len()));
        let notify = Arc::new(Notify::new());
        let notify_reader = notify.clone();

        let (tx, rx) = async_broadcast::broadcast(100);
        let metadata = tokio::fs::metadata(&path)
            .await
            .expect("Unable to read metadata");
        let file_name = path.split('/').last().unwrap_or("unknown").to_string();
        let bar = m
            .add(ProgressBar::new(metadata.len()))
            .with_message(file_name);
        bar.set_style(style.clone());

        let scrape_handle = tokio::spawn(async move {
            scrape_source_data(path, tx, notify_reader, bar).await;
        });
        handles.push(scrape_handle);

        for source in sources {
            let rx = rx.clone();
            let notify_loader = notify.clone();
            let counter = counter.clone();
            let source_code = source.format.load.clone();
            let filter_condition = source.format.filter.clone();
            let db_clone = db.clone();

            handles.push(tokio::spawn(async move {
                let mut compiled_program = match ingest::CompiledProgram::new(
                    &source_code,
                    filter_condition.as_deref(),
                ) {
                    Ok(program) => program,
                    Err(_) => {
                        error!("failed to compile source code, exiting...");
                        std::process::exit(1);
                    }
                };

                if counter.fetch_sub(1, Ordering::SeqCst) == 1 {
                    notify_loader.notify_one();
                }

                let mut rx = rx;
                while let Ok(message) = rx.recv().await {
                    let wrapped_message = serde_json::json!({ "msg": message });
                    match compiled_program.resolve(wrapped_message) {
                        Ok(resolved_message) => {
                            if let Some(graph_data) = resolved_message.get("_meerkat_") {
                                process_vertices(graph_data, &db_clone).await;
                                process_edges(graph_data, &db_clone).await;
                            }
                        }
                        Err(err) => error!("{err}"),
                    }
                }
            }));
        }
    }

    // Collect action tables for changefeed polling
    let action_tables: Vec<String> = compilers
        .iter()
        .flat_map(|c| c.action_tables())
        .collect();

    // Build output queries keyed by table (for printing changefeed results)
    let result_queries: Vec<String> = compilers
        .iter()
        .flat_map(|c| c.action_tables().into_iter().map(|t| c.result_query(&t)))
        .collect();

    // Spawn a changefeed poller that prints new matches in real-time
    let show_time = std::env::var("RUST_LOG").is_ok();
    let poll_db = db.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_clone = stop.clone();
    let match_count = Arc::new(AtomicUsize::new(0));
    let match_count_clone = match_count.clone();
    let mp = m.clone();

    let poller = if !action_tables.is_empty() {
        let tables = action_tables.clone();
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(tokio::time::Duration::from_secs(1));
            // Track last versionstamp per table (start at 0)
            let mut versionstamps: Vec<u64> = vec![0; tables.len()];

            loop {
                ticker.tick().await;
                if stop_clone.load(Ordering::Relaxed) {
                    break;
                }
                for (i, table) in tables.iter().enumerate() {
                    let query = format!(
                        "SHOW CHANGES FOR TABLE {table} SINCE {} LIMIT 1000",
                        versionstamps[i]
                    );
                    let mut result = match poll_db.query(&query).await {
                        Ok(r) => r,
                        Err(_) => continue,
                    };
                    let rows: Vec<serde_json::Value> = result.take(0).unwrap_or_default();
                    for row in &rows {
                        if let Some(vs) = row["versionstamp"].as_u64() {
                            versionstamps[i] = vs + 1;
                        }
                        if let Some(changes) = row["changes"].as_array() {
                            for change in changes {
                                if let Some(record) = change.get("update") {
                                    if let Some(obj) = record.as_object() {
                                        // Skip table definition entries
                                        if !obj.contains_key("id") {
                                            continue;
                                        }
                                        // Strip internal fields, keep only content
                                        let filtered: serde_json::Map<String, serde_json::Value> =
                                            obj.iter()
                                                .filter(|(k, _)| k.as_str() != "id" && k.as_str() != "in" && k.as_str() != "out")
                                                .map(|(k, v)| (k.clone(), v.clone()))
                                                .collect();
                                        let output = serde_json::Value::Object(filtered);
                                        let line = if show_time {
                                            let now = chrono::Utc::now().format("%H:%M:%S%.3f");
                                            format!("[{now}] {output}")
                                        } else {
                                            format!("{output}")
                                        };
                                        mp.suspend(|| println!("{line}"));
                                        match_count_clone.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }))
    } else {
        None
    };

    for handle in handles {
        handle.await.expect("Task failed");
    }

    // Catch up any matches missed by events (poller stays active to stream these too)
    for compiler in &compilers {
        compiler.catch_up(db).await.expect("Catch-up query failed");
    }

    // Give the poller time to detect catch_up results via changefeed
    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

    // Now stop the poller
    stop.store(true, Ordering::Relaxed);
    if let Some(poller) = poller {
        poller.await.expect("Poller failed");
    }

    // Final: print any matches the poller missed (e.g., from catch_up)
    let mut results = Vec::new();
    for (i, query) in result_queries.iter().enumerate() {
        let _ = i;
        let mut result = db.query(query.as_str()).await.expect("Unable to query results");
        let rows: Vec<serde_json::Value> = result.take(0).unwrap_or_default();
        results.extend(rows);
    }
    // Also gather no-action pattern results
    for compiler in &compilers {
        if compiler.action_tables().is_empty() {
            let rows = compiler
                .query_results(db)
                .await
                .expect("Unable to query results");
            results.extend(rows);
        }
    }

    let already = match_count.load(Ordering::Relaxed);
    if results.len() > already {
        for row in results.iter().skip(already) {
            let line = if show_time {
                let now = chrono::Utc::now().format("%H:%M:%S%.3f");
                format!("[{now}] {row}")
            } else {
                format!("{row}")
            };
            m.suspend(|| println!("{line}"));
        }
    } else if results.is_empty() && already == 0 {
        m.suspend(|| println!("No matches found."));
    }

    results
}

fn parse_config(path: &str) -> Config {
    let content = std::fs::read_to_string(path).expect("could not read file");
    let no_comments: String = content
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim_end();
            if trimmed.trim_start().starts_with('#') {
                None
            } else if let Some(pos) = trimmed.find('#') {
                Some(&trimmed[..pos])
            } else {
                Some(trimmed)
            }
        })
        .collect::<Vec<&str>>()
        .join("\n");
    serde_yaml::from_str(&no_comments).expect("Unable to parse config file")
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
    let variables = cli.variable.iter().fold(HashMap::new(), |mut acc, var| {
        if let Some((key, value)) = var.split_once('=') {
            acc.insert(format!("${}", key), value.to_string());
        }
        acc
    });

    let db = database::Database::new(
        &cli.db_url,
        cli.db_ns,
        cli.db_name,
        cli.db_user,
        cli.db_password,
    )
    .await
    .expect("Unable to connect to database")
    .client;

    println!("Searching for patterns...");
    println!();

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

        // Clean up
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
