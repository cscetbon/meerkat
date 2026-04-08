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
    let config_content = std::fs::read_to_string(&cli.config).expect("could not read file");
    let config_content_no_comments: String = config_content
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

    let config: Config =
        serde_yaml::from_str(&config_content_no_comments).expect("Unable to parse config file");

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

    debug!("\nVariables: \n{:?}", variables);
    debug!("\nConfig: \n{:?}", config);

    let mut handles = Vec::new();
    let m = MultiProgress::new();
    let style = ProgressStyle::with_template(
        "[{percent}%] {bar:100} {decimal_bytes:>10}/{decimal_total_bytes:10} {msg}",
    )
    .unwrap()
    .progress_chars("##-");

    for source in config.sources.iter() {
        debug!("\nFilter: \n{:?}", source.format.filter);
        debug!("\nLoad: \n{}", source.format.load);
    }

    // Compile patterns into SurrealDB DEFINE EVENT statements and execute them.
    // Pattern matching now happens inside the database — no Rust-side event loop needed.
    let mut compilers = Vec::new();
    let mut result_tables = Vec::new();
    for pattern in &config.patterns {
        let input = &pattern.r#match;
        debug!("\nPattern: \n{}", input);
        let compiler = PatternCompiler::new(input).expect("Unable to compile pattern");
        result_tables.extend(compiler.result_tables());
        compiler
            .execute(&db)
            .await
            .expect("Unable to execute pattern DDL");
        compilers.push(compiler);
    }

    for (path, group) in &config
        .sources
        .iter()
        .chunk_by(|source| resolve_path(&source.path, &variables))
    {
        debug!("Path: {}", path);
        let sources: Vec<_> = group.collect();
        let counter = Arc::new(AtomicUsize::new(sources.len()));
        let notify = Arc::new(Notify::new());
        let notify_reader = notify.clone();

        let (tx, rx) = async_broadcast::broadcast(100);
        let metadata = tokio::fs::metadata(&path)
            .await
            .expect("Unable to read metadata");

        let file_name = path
            .clone()
            .split('/')
            .last()
            .unwrap_or("unknown")
            .to_string();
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

            let load_handle = tokio::spawn(async move {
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
                debug!("\nCompiled program: \n{:?}", compiled_program);

                // Decrement the counter when a subscriber finishes
                if counter.fetch_sub(1, Ordering::SeqCst) == 1 {
                    // If the counter reaches 0, notify the ingestion task
                    debug!("Notify one as we reached the number of threads");
                    notify_loader.notify_one();
                }

                debug!("Starting reading messages");
                debug!("rx is {:?}", rx);
                let mut rx = rx;
                while let Ok(message) = rx.recv().await {
                    debug!("Received line: {}", message);
                    let wrapped_message = serde_json::json!({ "msg": message });
                    debug!("Message passed to resolve: {}", wrapped_message);
                    match compiled_program.resolve(wrapped_message) {
                        Ok(resolved_message) => {
                            debug!("Message resolved successfully: {:?}", resolved_message);
                            if let Some(graph_data) = resolved_message.get("_meerkat_") {
                                process_vertices(graph_data, &db_clone).await;
                                process_edges(graph_data, &db_clone).await;
                            }
                        }
                        Err(err) => error!("{err}"),
                    }
                }
                debug!("Ending load_data process");
                println!("Load data finished with source_code: {}", source_code);
            });
            handles.push(load_handle);
        }
    }

    for handle in handles {
        handle.await.expect("Task failed");
    }

    // Catch-up: find any matches missed due to concurrent edge creation
    for compiler in &compilers {
        compiler
            .catch_up(&db)
            .await
            .expect("Catch-up query failed");
    }

    // Report pattern match results with output fields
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
            println!("Pattern matches in '{table}': {}", rows.len());
            for row in &rows {
                println!("  {row}");
            }
        }
    }

}
