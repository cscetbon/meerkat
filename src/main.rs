use crate::prelude::*;
#[macro_use]
extern crate pest_derive;
use async_broadcast;
use chrono::TimeZone;
use dirs;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use itertools::Itertools;
use log::{debug, error};
use pattern::Event;
use pattern::matching::Patch;
use pattern::matching::pattern_matcher::PatternMatcher;
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use surrealdb::engine::any::Any;
use surrealdb::opt::Resource;
use surrealdb::{RecordId, Surreal};
use tokio::sync::Notify;
use tokio_stream::StreamExt;

mod cli;
mod database;
mod graph;
mod ingest;
mod pattern;
mod prelude;
mod sources;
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
    bar.set_position(headers.position().unwrap().byte());
    let mut records = rdr.into_records();

    while let Some(record) = records.next().await {
        let record = record.expect("Unable to read record");
        let json: serde_json::Value = headers
            .iter()
            .zip(record.iter())
            .map(|(k, v)| {
                let value = serde_json::from_str(v)
                    .unwrap_or_else(|_| serde_json::Value::String(v.to_string()));
                (k.to_string(), value)
            })
            .collect::<serde_json::Map<String, serde_json::Value>>()
            .into();
        bar.set_position(record.position().unwrap().byte());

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

async fn load_data(
    mut rx: async_broadcast::Receiver<serde_json::Value>,
    notify: Arc<Notify>,
    counter: Arc<AtomicUsize>,
    source_code: &str,
    filter_condition: Option<&str>,
    db: Surreal<Any>,
    pattern_tx: async_broadcast::Sender<Event>,
) {
    let mut compiled_program = match ingest::CompiledProgram::new(source_code, filter_condition) {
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
        notify.notify_one();
    }

    debug!("Starting reading messages");
    debug!("rx is {:?}", rx);
    while let Ok(message) = rx.recv().await {
        debug!("Received line: {}", message);
        let wrapped_message = serde_json::json!({ "msg": message });
        debug!("Message passed to resolve: {}", wrapped_message);
        match compiled_program.resolve(wrapped_message) {
            Ok(resolved_message) => {
                debug!("Message resolved successfully: {:?}", resolved_message);
                if let Some(graph_data) = resolved_message.get("_meerkat_") {
                    process_vertices(graph_data, &db).await;
                    process_edges(graph_data, &db, &pattern_tx).await;
                }
            }
            Err(err) => error!("{err}"),
        }
    }
    debug!("Ending load_data process");
}

fn handle_timestamp(content: &mut serde_json::Value) {
    if let serde_json::Value::Object(ref mut map) = *content {
        let datetime = map
            .get("timestamp")
            .and_then(|t| t.as_i64())
            .map(|t| chrono::Utc.timestamp_opt(t, 0).unwrap())
            .unwrap_or_else(chrono::Utc::now);
        map.insert("timestamp".to_string(), datetime.to_rfc3339().into());
    }
}

async fn process_vertices(graph_data: &serde_json::Value, db: &Surreal<Any>) {
    if let Some(vertices) = graph_data.get("vertices") {
        let vertices = vertices.as_array().unwrap();
        for vertex in vertices {
            let vertex_id = get_node_id(vertex, "id".to_string());
            let mut content = vertex.get("content").unwrap().clone();
            handle_timestamp(&mut content);
            debug!("Upserting Vertex {} with content {}", vertex_id, content);
            let output: Result<surrealdb::Value, surrealdb::Error> =
                db.upsert(Resource::from(&vertex_id)).merge(content).await;
            match output {
                Ok(_) => {
                    debug!("Vertex updated successfully: {}", vertex_id);
                }
                Err(err) => {
                    error!("Failed to update vertex '{}': {}", vertex_id, err)
                }
            }
        }
    }
}

async fn process_edges(
    graph_data: &serde_json::Value,
    db: &Surreal<Any>,
    pattern_tx: &async_broadcast::Sender<Event>,
) {
    fn is_patch_empty(result: &mut surrealdb::Response) -> bool {
        let v: Vec<Vec<Patch>> = result.take(0).unwrap();
        v.is_empty() || v[0].is_empty()
    }

    if let Some(edges) = graph_data.get("edges") {
        for edge in edges.as_array().unwrap() {
            debug!("Edge: {:?}", edge);
            let from = get_node_id(edge, "from".to_string());
            let to = get_node_id(edge, "to".to_string());
            let name = edge.get("name").unwrap().as_str().unwrap();
            let direction = edge.get("direction").unwrap().as_str().unwrap();
            let mut content = edge.get("content").unwrap().clone();
            handle_timestamp(&mut content);
            let timestamp = content.get("timestamp").unwrap().as_str().unwrap();
            debug!("Upserting Edge {} with content {}", name, content);
            let relation = format!("{from}{direction}{name}{direction}{to}");
            let query = format!("RELATE {relation} CONTENT {content} RETURN DIFF");
            debug!("Query: {}", query);

            match db.query(&query).await {
                Ok(mut result) => {
                    if is_patch_empty(&mut result) {
                        return;
                    }
                    debug!("Edge created successfully: {relation}");
                    let id = match name.contains(':') {
                        true => name.to_string(),
                        false => format!(
                            "{}:{}",
                            name,
                            content.get("id").and_then(|v| v.as_str()).unwrap()
                        ),
                    };
                    dbg!(&id);
                    let json = Event::Edge {
                        id: id.parse().unwrap(),
                        r#in: from,
                        out: to,
                        timestamp: chrono::DateTime::parse_from_rfc3339(timestamp)
                            .unwrap()
                            .with_timezone(&chrono::Utc),
                    };
                    dbg!(&json);
                    println!("Broadcasting edge to pattern matchers");
                    if pattern_tx.broadcast(json.clone()).await.is_err() {
                        println!("ERROR WHEN BROADCASTING MESSAGE");
                        error!("Failed to send message {json:?}, will retry");
                        let mut backoff = 1;
                        while let Err(e) = pattern_tx.try_broadcast(json.clone()) {
                            error!("Failed to send message {json:?}: {e}");
                            tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
                            backoff = (backoff * 2).min(64); // Exponential backoff with a max of 64 seconds
                        }
                    }
                    println!("Message broadcasted successfully");
                }
                Err(err) => {
                    error!("Failed to create edge {}{}{}: {}", from, direction, to, err)
                }
            }
        }
    }
}

fn get_node_id(node: &serde_json::Value, field: String) -> RecordId {
    let node_id = node.get(field).unwrap();
    let node_id_map = node_id
        .as_object()
        .expect("node ID should be a map with one element");
    debug!("Node ID map: {:?}", node_id_map);
    let (key, value) = node_id_map
        .iter()
        .next()
        .expect("node ID map should have one element");
    let value = match &value {
        serde_json::Value::String(s) => format!("`{}`", s.clone()),
        _ => value.to_string(),
    };
    let node_id: RecordId = format!("{key}:{value}")
        .parse()
        .expect("couldn't parse RecordId");
    debug!("RecordId: {:?}", node_id);
    node_id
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
    env_logger::init();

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

    let mut pattern_matchers = Vec::new();
    for pattern in &config.patterns {
        let input = &pattern.r#match;
        debug!("\nPattern: \n{}", input);
        pattern_matchers
            .push(PatternMatcher::new(input, db.clone()).expect("Unable to compile pattern"));
    }

    {
        let (pattern_tx, pattern_rx) = async_broadcast::broadcast(100);

        for pattern_matcher in pattern_matchers {
            let mut pattern_rx = pattern_rx.clone();
            let handle = tokio::spawn(async move {
                while let Ok(event) = pattern_rx.recv().await {
                    println!("Receive event from pattern_rx {event:?}");
                    if let Some(records) = pattern_matcher.match_event(&event).await {
                        //TODO implement logic to handle actions
                        println!("We got a matching record");
                        dbg!(&records);
                    } else {
                        //TODO to remove
                        println!("No matching record found");
                    }
                }
                println!("Pattern matcher finished");
            });
            handles.push(handle);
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
                let pattern_tx = pattern_tx.clone();

                let load_handle = tokio::spawn(async move {
                    load_data(
                        rx,
                        notify_loader,
                        counter,
                        &source_code,
                        filter_condition.as_deref(),
                        db_clone,
                        pattern_tx,
                    )
                    .await;
                });
                handles.push(load_handle);
            }
        }
    }

    for handle in handles {
        handle.await.expect("Task failed");
    }
}
