use crate::prelude::*;
#[macro_use]
extern crate pest_derive;
use crate::utils::get_node_id;
use async_broadcast;
use chrono::TimeZone;
use dirs;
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
    // Wait until all subscribers are ready (i.e., Notify is triggered)
    debug!("Waiting on notified");
    notify.notified().await;
    debug!("Got notified");
    debug!("Opening file {path}");

    let file = tokio::fs::File::open(&path)
        .await
        .expect("Unable to open file");
    debug!("File {} opened", path);

    let reader = tokio::io::BufReader::new(file);
    let mut rdr = csv_async::AsyncReader::from_reader(reader);
    let headers = rdr.headers().await.expect("Unable to read headers").clone();

    // Deterministic per-row metadata:
    // - source: the resolved file path for this reader task (unique per grouped ingestion)
    // - csv.byte_offset: stable offset for a given file content and CSV parser behavior
    // - csv.row_index: monotonically increasing within this reader task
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
            error!("Failed to send message, will retry");
            let mut backoff = 1;
            while tx.try_broadcast(json.clone()).is_err() {
                error!("Failed to send message from {}", path);
                tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(64); // Exponential backoff with a max of 64 seconds
            }
        }
    }
    debug!("Ending scrape_source_data process");
}

fn handle_timestamp(content: &mut serde_json::Value) {
    fn deterministic_synthetic_timestamp_from_meta(
        content: &serde_json::Value,
    ) -> chrono::DateTime<chrono::Utc> {
        // Build a deterministic timestamp based on ingestion metadata injected by `scrape_source_data`.
        //
        // Goal: identical replays of the same CSV produce identical timestamps (and therefore idempotent
        // pre/post timestamp-based matching).
        //
        // Strategy:
        // - Base epoch: 2020-01-01T00:00:00Z
        // - Add a small per-source offset (hash of source path)
        // - Add per-row offset based on csv.byte_offset (or row_index if byte_offset missing)
        //
        // NOTE: This does not attempt to preserve real-world event times; it provides a stable ordering key.
        let base = chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);

        let meta = content.get("_meerkat_meta");

        let source = meta
            .and_then(|m| m.get("source"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown_source");

        // Simple deterministic hash (FNV-1a 64-bit) implemented inline to avoid new deps.
        let mut hash: u64 = 0xcbf29ce484222325;
        for b in source.as_bytes() {
            hash ^= *b as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }

        let source_offset_secs: i64 = (hash % 86_400) as i64; // <= 1 day

        let byte_offset = meta
            .and_then(|m| m.get("csv"))
            .and_then(|c| c.get("byte_offset"))
            .and_then(|v| v.as_u64());

        let row_index = meta
            .and_then(|m| m.get("csv"))
            .and_then(|c| c.get("row_index"))
            .and_then(|v| v.as_u64());

        // Use byte_offset if present (more stable across filters), else fall back to row_index.
        let row_offset_millis: i64 = if let Some(b) = byte_offset {
            // spread by bytes; cap at ~24h worth of millis to avoid overflow or huge jumps
            (b % 86_400_000) as i64
        } else if let Some(i) = row_index {
            (i % 86_400_000) as i64
        } else {
            0
        };

        base + chrono::Duration::seconds(source_offset_secs)
            + chrono::Duration::milliseconds(row_offset_millis)
    }

    // Compute fallback timestamp *before* taking a mutable borrow of `content` as a map,
    // so we don't trip the borrow checker.
    let synthetic = deterministic_synthetic_timestamp_from_meta(content);

    if let serde_json::Value::Object(ref mut map) = *content {
        // Normalize timestamp:
        // - If `timestamp` is RFC3339 string: keep it (normalized via parse/format).
        // - If `timestamp` is integer: treat as epoch seconds.
        // - Otherwise: use deterministic synthetic timestamp from `_meerkat_meta`.
        let parsed: Option<chrono::DateTime<chrono::Utc>> = match map.get("timestamp") {
            Some(serde_json::Value::String(s)) => chrono::DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.with_timezone(&chrono::Utc)),
            Some(serde_json::Value::Number(n)) => n
                .as_i64()
                .and_then(|t| chrono::Utc.timestamp_opt(t, 0).single()),
            _ => None,
        };

        let datetime = parsed.unwrap_or(synthetic);
        map.insert("timestamp".to_string(), datetime.to_rfc3339().into());
    }
}

async fn upsert_vertex(vertex: &serde_json::Value, db: &Surreal<Any>) {
    let vertex_id = get_node_id(vertex, "id");
    let mut content = vertex.get("content").unwrap().clone();
    handle_timestamp(&mut content);
    debug!("Upserting Vertex {} with content {}", vertex_id, content);

    let retry_strategy = ExponentialBackoff::from_millis(500)
        .max_delay(std::time::Duration::from_secs(64))
        .map(jitter) // Add jitter to avoid thundering herd problem
        .take(10);

    let result = Retry::spawn(retry_strategy, || async {
        debug!(
            "Attempting to upsert Vertex {} with content {}",
            vertex_id, content
        );
        db.upsert(Resource::from(&vertex_id))
            .merge(content.clone())
            .await
    })
    .await;

    match result {
        Ok(_) => {
            debug!("Vertex updated successfully: {}", vertex_id);
        }
        Err(err) => {
            error!("Failed to update vertex '{}': {}", vertex_id, err);
        }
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
            debug!("Edge: {:?}", edge);
            let from = get_node_id(edge, "from");
            let to = get_node_id(edge, "to");
            let id = get_node_id(edge.get("content").unwrap(), "id");
            let direction = edge.get("direction").unwrap().as_str().unwrap();
            let mut content = edge.get("content").unwrap().clone();
            handle_timestamp(&mut content);
            if let serde_json::Value::Object(ref mut map) = content {
                map.remove("id");
            }
            debug!("Upserting Edge {} with content {}", id, content);
            let relation = format!("{from}{direction}{id}{direction}{to}");
            let query = format!("RELATE {relation} CONTENT {content}");
            debug!("Query: {}", query);

            match db.query(&query).await {
                Ok(_) => {
                    debug!("Edge created successfully: {relation}");
                }
                Err(err) => {
                    error!("Failed to create edge {}{}{}: {}", from, direction, to, err)
                }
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
    debug!("\nPath {} replaced with {}", path, resolved_path);

    resolved_path
}

/// Run the full pipeline: compile patterns, ingest CSV data, catch up, return results.
async fn run_pipeline(
    config: &Config,
    variables: &HashMap<String, String>,
    db: &Surreal<Any>,
) -> Vec<(String, Vec<serde_json::Value>)> {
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

    for handle in handles {
        handle.await.expect("Task failed");
    }

    for compiler in &compilers {
        compiler.catch_up(db).await.expect("Catch-up query failed");
    }

    let mut results = Vec::new();
    for compiler in &compilers {
        for table in compiler.result_tables() {
            let exprs = compiler.output_select_expr();
            let select = if exprs.is_empty() {
                "*".to_string()
            } else {
                exprs.join(", ")
            };
            let query = format!("SELECT {select} FROM {table}");
            let mut result = db.query(&query).await.expect("Unable to query results");
            let rows: Vec<serde_json::Value> = result.take(0).unwrap_or_default();
            results.push((table, rows));
        }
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

    let results = run_pipeline(&config, &variables, &db).await;

    for (table, rows) in &results {
        println!("Pattern matches in '{table}': {}", rows.len());
        for row in rows {
            println!("  {row}");
        }
    }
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

        assert_eq!(results.len(), 1);
        let (table, rows) = &results[0];
        assert_eq!(table, "acted_and_directed");

        // Keanu (123) acted + directed both movies. Morgan (456) only acted.
        assert_eq!(rows.len(), 2, "Keanu acted+directed 2 movies, Morgan did not direct any");

        let movies: Vec<&str> = rows.iter().map(|r| r["movie"].as_str().unwrap()).collect();
        assert!(movies.contains(&"The Matrix"));
        assert!(movies.contains(&"Gran Torino"));

        for row in rows {
            assert_eq!(row["person"], "Keanu Reeves");
        }
    }
}
