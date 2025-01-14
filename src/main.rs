use crate::prelude::*;
use async_broadcast;
use dirs;
use itertools::Itertools;
use log::{debug, error};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::io::AsyncBufReadExt;
use tokio::sync::Notify;

mod cli;
mod graph;
mod ingest;
use ingest::CompiledProgram;
mod prelude;
mod sources;
mod utils;

async fn scrape_source_data(
    path: String,
    tx: async_broadcast::Sender<serde_json::Value>,
    notify: Arc<Notify>,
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
    let mut lines = reader.lines();

    let mut header = lines
        .next_line()
        .await
        .expect("Unable to read line")
        .expect("Header is missing");

    header = utils::remove_bom_with_encoding_rs(&header);

    let headers: Vec<&str> = header.split(',').collect();
    debug!("Headers: {:?}", headers);

    while let Some(line) = lines.next_line().await.expect("Unable to read line") {
        let values: Vec<&str> = line.split(',').collect();
        let json: serde_json::Value = headers
            .iter()
            .cloned()
            .zip(values.iter().cloned())
            .map(|(k, v)| (k.to_string(), serde_json::Value::String(v.to_string())))
            .collect::<serde_json::Map<String, serde_json::Value>>()
            .into();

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
    debug!("Ending scrape_source_data process")
}

async fn load_data(
    mut rx: async_broadcast::Receiver<serde_json::Value>,
    notify: Arc<Notify>,
    counter: Arc<AtomicUsize>,
    source_code: &str,
    filter_condition: Option<&str>,
) {
    let mut compiled_program = match CompiledProgram::new(source_code, filter_condition) {
        Ok(program) => program,
        Err(e) => {
            error!(
                "Failed to compile source code:\n{}\n\nError details:\n{:?}\n\nExiting...",
                source_code, e
            );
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
            Ok(resolved) => {
                debug!("Resolved program: {}", resolved);
            }
            Err(e) => {
                debug!("Error resolving message: {}", e);
            }
        }
    }
    debug!("Ending load_data process")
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

fn insert_source_or_increase_counter(
    source_map: &mut HashMap<String, Arc<AtomicUsize>>,
    path: &str,
) {
    if let Some(counter) = source_map.get_mut(path) {
        counter.fetch_add(1, Ordering::SeqCst);
    } else {
        source_map.insert(path.to_string(), Arc::new(AtomicUsize::new(1)));
    }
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

    debug!("\nVariables: \n{:?}", variables);
    debug!("\nConfig: \n{:?}", config);

    let mut source_map: HashMap<String, Arc<AtomicUsize>> = HashMap::new();

    for source in config.sources.iter() {
        let path = resolve_path(&source.path, &variables);
        insert_source_or_increase_counter(&mut source_map, &path);
    }

    let mut handles = Vec::new();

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
        let scrape_handle = tokio::spawn(async move {
            scrape_source_data(path, tx, notify_reader).await;
        });
        handles.push(scrape_handle);

        for source in sources {
            let rx = rx.clone();
            let notify_loader = notify.clone();
            let counter = counter.clone();
            let source_code = source.format.load.clone();
            let filter_condition = source.format.filter.clone();

            let load_handle = tokio::spawn(async move {
                load_data(
                    rx,
                    notify_loader,
                    counter,
                    &source_code,
                    filter_condition.as_deref(),
                )
                .await;
            });
            handles.push(load_handle);
        }
    }

    for source in config.sources.iter() {
        debug!("\nFilter: \n{:?}", source.format.filter);
        debug!("\nLoad: \n{}", source.format.load);
    }

    for pattern in &config.patterns {
        debug!("\nPattern: \n{}", pattern.r#match);
    }

    for handle in handles {
        handle.await.expect("Task failed");
    }
}
