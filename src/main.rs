use crate::prelude::*;
#[macro_use]
extern crate pest_derive;
use crate::utils::get_node_id;
use async_broadcast;
use chrono::TimeZone;
use dirs;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use itertools::Itertools;
use pattern::Event;
use pattern::matching::Patch;
use pattern::matching::pattern_matcher::PatternMatcher;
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
            let from = get_node_id(edge, "from");
            let to = get_node_id(edge, "to");
            let id = get_node_id(edge.get("content").unwrap(), "id");
            let direction = edge.get("direction").unwrap().as_str().unwrap();
            let mut content = edge.get("content").unwrap().clone();
            handle_timestamp(&mut content);
            if let serde_json::Value::Object(ref mut map) = content {
                map.remove("id");
            }
            let timestamp = content.get("timestamp").unwrap().as_str().unwrap();
            debug!("Upserting Edge {} with content {}", id, content);
            let relation = format!("{from}{direction}{id}{direction}{to}");
            let query = format!("RELATE {relation} CONTENT {content} RETURN DIFF");
            debug!("Query: {}", query);

            match db.query(&query).await {
                Ok(mut result) => {
                    if is_patch_empty(&mut result) {
                        return;
                    }
                    debug!("Edge created successfully: {relation}");

                    let json = Event::Edge {
                        id,
                        r#in: from,
                        out: to,
                        timestamp: chrono::DateTime::parse_from_rfc3339(timestamp)
                            .unwrap()
                            .with_timezone(&chrono::Utc),
                    };
                    debug!(?json);
                    println!("Broadcasting edge to pattern matchers");
                    if pattern_tx.broadcast(json.clone()).await.is_err() {
                        println!("ERROR WHEN BROADCASTING MESSAGE");
                        error!("Failed to send message {json:?}, will retry");
                        let mut backoff = 1;
                        while let Err(e) = pattern_tx.try_broadcast(json.clone()) {
                            error!("Failed to send message {json:?}: {e}");
                            tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
                            backoff = (backoff * 2).min(60); // Exponential backoff with a max of 60 seconds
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
            let mut pattern_rx: async_broadcast::Receiver<Event> = pattern_rx.clone();

            let process_event = {
                let db = db.clone();
                move |event: Event, pattern_matcher: Arc<PatternMatcher>| {
                    let db = db.clone();
                    async move {
                        debug!("Processing event: {event:?}");
                        // Check condition to decide whether to retry
                        // Check if vertices exist before processing
                        let vertices_check_result = match event.vertices_exist(&db).await {
                            Ok(vertices_exist) if !vertices_exist => {
                                debug!("Vertices do not exist, retrying later... {:?}", event);
                                Some(format!("Vertices do not exist for event: {:?}", event))
                            }
                            Err(err) => {
                                error!("Error checking if vertices exist: {err}");
                                Some(format!("Error checking vertices existence: {err}"))
                            }
                            _ => {
                                debug!("Vertices exist, no need to retry 🙌 {:?}", event);
                                None // Vertices exist, continue processing
                            }
                        };

                        if let Some(error_message) = vertices_check_result {
                            debug!("Returning early due to error: {}", error_message);
                            return Err(error_message);
                        }

                        if let Some(records) = pattern_matcher.match_event(&event).await {
                            error!("We got a matching record");
                            debug!(?records);
                        } else {
                            debug!(
                                "No matching record found for this edge type - this is normal for edge types not in patterns"
                            );
                        }
                        Ok(())
                    }
                }
            };

            let pattern_matcher = Arc::new(pattern_matcher);

            // Spawn a single task to process events and handle retries using a VecDeque
            let handle = tokio::spawn({
                let pattern_matcher = pattern_matcher.clone();
                let process_event = process_event.clone();
                async move {
                    use std::collections::VecDeque;
                    let mut retry_queue: VecDeque<Event> = VecDeque::new();

                    // Define a function to drain the retry queue with a max retry count per event
                    async fn drain_queue<F>(
                        retry_queue: &mut std::collections::VecDeque<Event>,
                        pattern_matcher: Arc<PatternMatcher>,
                        process_event: &F,
                    ) where
                        F: Fn(
                                Event,
                                Arc<PatternMatcher>,
                            ) -> std::pin::Pin<
                                Box<dyn std::future::Future<Output = Result<(), String>> + Send>,
                            > + Sync,
                    {
                        if retry_queue.is_empty() {
                            return;
                        }
                        let max_count = retry_queue.len() * 5;
                        let mut retry_counts = 0;
                        while let Some(event) = retry_queue.pop_front() {
                            let event_clone = event.clone();
                            if let Err(err) =
                                process_event(event_clone, pattern_matcher.clone()).await
                            {
                                retry_counts += 1;
                                error!(
                                    "Error processing retry event: {}, retry count: {}. Moving it to the back of the queue",
                                    err, retry_counts
                                );
                                retry_queue.push_back(event);
                            }
                            if retry_counts >= max_count {
                                error!("Event failed after 5 retries, dropping from queue");
                                break;
                            }
                        }
                    }

                    // Wrap process_event so it can be passed to drain_queue
                    let process_event_boxed =
                        |event: Event, pattern_matcher: Arc<PatternMatcher>| {
                            Box::pin(process_event(event, pattern_matcher))
                                as std::pin::Pin<
                                    Box<
                                        dyn std::future::Future<Output = Result<(), String>> + Send,
                                    >,
                                >
                        };

                    loop {
                        // Always prioritize new events from the channel
                        match pattern_rx.try_recv() {
                            Ok(event) => {
                                if let Err(err) =
                                    process_event(event.clone(), pattern_matcher.clone()).await
                                {
                                    // Push failed event to the back (treated last)
                                    retry_queue.push_back(event);
                                    error!(
                                        "Error processing event: {}, pushed to retry queue",
                                        err
                                    );
                                }
                            }
                            Err(async_broadcast::TryRecvError::Empty) => {
                                // No new event, so try to process retry queue (from the front, oldest first)
                                if let Some(event) = retry_queue.pop_front() {
                                    if let Err(err) =
                                        process_event(event.clone(), pattern_matcher.clone()).await
                                    {
                                        // If still fails, push it to the back (treated last)
                                        error!(
                                            "Error processing retry event: {}, moving it to the back of the queue",
                                            err
                                        );
                                        retry_queue.push_back(event);
                                    }
                                    continue;
                                }
                                // No events to process, block until a new event arrives
                                match pattern_rx.recv().await {
                                    Ok(event) => {
                                        if let Err(err) =
                                            process_event(event.clone(), pattern_matcher.clone())
                                                .await
                                        {
                                            retry_queue.push_back(event);
                                            error!(
                                                "Error processing event: {}, pushed to retry queue",
                                                err
                                            );
                                        }
                                    }
                                    Err(async_broadcast::RecvError::Closed) => {
                                        drain_queue(
                                            &mut retry_queue,
                                            pattern_matcher.clone(),
                                            &process_event_boxed,
                                        )
                                        .await;
                                        break;
                                    }
                                    Err(async_broadcast::RecvError::Overflowed(_)) => {
                                        continue;
                                    }
                                }
                            }
                            Err(async_broadcast::TryRecvError::Closed) => {
                                drain_queue(
                                    &mut retry_queue,
                                    pattern_matcher.clone(),
                                    &process_event_boxed,
                                )
                                .await;
                                break;
                            }
                            Err(async_broadcast::TryRecvError::Overflowed(_)) => {
                                continue;
                            }
                        }
                    }
                    println!("Pattern matcher finished");
                }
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
                    println!("Load data finished with source_code: {}", source_code);
                });
                handles.push(load_handle);
            }
        }
    }

    for handle in handles {
        handle.await.expect("Task failed");
    }
}
