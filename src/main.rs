use crate::prelude::*;
use async_broadcast;
use dirs;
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
    println!("Waiting on notified");
    notify.notified().await;
    println!("Got notified");
    println!("Opening file {path}");

    let file = tokio::fs::File::open(&path)
        .await
        .expect("Unable to open file");

    println!("File {} opened", path);

    let reader = tokio::io::BufReader::new(file);
    let mut lines = reader.lines();

    let mut header = lines
        .next_line()
        .await
        .expect("Unable to read line")
        .expect("Header is missing");

    header = utils::remove_bom_with_encoding_rs(&header);

    let headers: Vec<&str> = header.split(',').collect();
    println!("Headers: {:?}", headers);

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
        println!("Notify one as we reached the number of threads");
        notify.notify_one();
    }

    println!("Starting reading messages");
    println!("rx is {:?}", rx);
    while let Ok(message) = rx.recv().await {
        println!("Received line: {}", message);
        let wrapped_message = serde_json::json!({ "msg": message });
        println!("Message passed to resolve: {}", wrapped_message);
        match compiled_program.resolve(wrapped_message) {
            Ok(resolved) => {
                println!("Resolved program: {}", resolved);
            }
            Err(e) => {
                debug!("Error resolving message: {}", e);
            }
        }
    }
    println!("Ending load_data process")
}

struct SourceData {
    tx: async_broadcast::Sender<serde_json::Value>,
    rx: async_broadcast::Receiver<serde_json::Value>,
    notify: Arc<Notify>,
    counter: Arc<AtomicUsize>,
    load_content: String,
    filter_condition: Option<String>,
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
    source_map: &mut HashMap<String, SourceData>,
    path: &str,
    load_content: String,
    filter_condition: Option<String>,
) {
    if let Some(source_data) = source_map.get_mut(path) {
        source_data.counter.fetch_add(1, Ordering::SeqCst);
    } else {
        let (tx, rx) = async_broadcast::broadcast(1000);
        let notify = Arc::new(Notify::new());
        source_map.insert(
            path.to_string(),
            SourceData {
                tx: tx.clone(),
                rx: rx.clone(),
                notify: notify.clone(),
                counter: Arc::new(AtomicUsize::new(1)),
                load_content,
                filter_condition,
            },
        );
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

    let mut config: Config =
        serde_yaml::from_str(&config_content_no_comments).expect("Unable to parse config file");

    let variables = cli.variable.iter().fold(HashMap::new(), |mut acc, var| {
        if let Some((key, value)) = var.split_once('=') {
            acc.insert(format!("${}", key), value.to_string());
        }
        acc
    });

    debug!("\nVariables: \n{:?}", variables);
    debug!("\nConfig: \n{:?}", config);

    let mut source_map: HashMap<String, SourceData> = HashMap::new();

    for source in config.sources.iter_mut() {
        let path = resolve_path(&source.path, &variables);
        let filter_condition = source.format.filter.clone();
        let load_content = source.format.load.clone();
        insert_source_or_increase_counter(&mut source_map, &path, load_content, filter_condition);
    }

    let mut handles = Vec::new();

    for (source_path, source_data) in source_map.iter() {
        let source_path = source_path.clone();
        let tx = source_data.tx.clone();
        let notify = source_data.notify.clone();
        // Spawn the ingestion task for each source
        let handle = tokio::spawn(async move {
            scrape_source_data(source_path, tx, notify).await;
        });
        handles.push(handle);
    }

    for (_, source_data) in source_map.iter() {
        for _ in 0..source_data.counter.load(Ordering::SeqCst) {
            let rx = source_data.rx.clone();
            let notify = source_data.notify.clone();
            let counter = source_data.counter.clone();
            let source_code = source_data.load_content.clone();
            let filter_condition = source_data.filter_condition.clone();

            // Spawn a subscriber task for each source
            let handle = tokio::spawn(async move {
                load_data(
                    rx,
                    notify,
                    counter,
                    &source_code,
                    filter_condition.as_deref(),
                )
                .await;
            });
            handles.push(handle);
        }
    }

    for source in config.sources.iter() {
        debug!("\nFilter: \n{:?}", source.format.filter);
        debug!("\nLoad: \n{}", source.format.load);
    }

    for pattern in &config.patterns {
        debug!("\nPattern: \n{}", pattern.r#match);
    }

    // if we don't drop source_map, the program will hang because it contains some handles to receivers
    drop(source_map);
    for handle in handles {
        handle.await.expect("Task failed");
    }
}
