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

    let mut source_map: HashMap<
        String,
        (
            async_broadcast::Sender<serde_json::Value>,
            async_broadcast::Receiver<serde_json::Value>,
            Arc<Notify>,
            Arc<AtomicUsize>,
            String,
            Option<String>,
        ),
    > = HashMap::new();

    for source in config.sources.iter_mut() {
        let mut path = source.path.clone();
        if let Some(value) = variables.get(&path) {
            path = value.clone();
        }
        if path.starts_with("~") {
            if let Some(home_dir) = dirs::home_dir() {
                path = path.replacen("~", home_dir.to_str().unwrap(), 1);
            }
        }
        debug!("\nPath {} replaced with {}", source.path, path);

        let filter_condition = source.format.filter.clone();
        let load_content = source.format.load.clone();

        // TODO see if there is a way to do it without cloning from the map and using referencees,
        // that way we don't even need to drop the map
        if let Some((_, _, _, counter, _, _)) = source_map.get_mut(&path) {
            counter.fetch_add(1, Ordering::SeqCst);
        } else {
            // let (tx, _) = broadcast::channel(1000);
            let (tx, rx) = async_broadcast::broadcast(1000);
            let notify = Arc::new(Notify::new());
            source_map.insert(
                path.clone(),
                (
                    tx.clone(),
                    rx.clone(),
                    notify.clone(),
                    Arc::new(AtomicUsize::new(1)),
                    load_content,
                    filter_condition,
                ),
            );
        }
    }

    let mut handles = Vec::new();

    for (source_path, (tx, _, notify, _, _, _)) in source_map.iter() {
        let source_path = source_path.clone();
        let tx = tx.clone();
        println!("tx has been cloned {:?}", tx);
        let notify = notify.clone();
        // Spawn the ingestion task for each source
        let handle = tokio::spawn(async move {
            scrape_source_data(source_path, tx, notify).await;
        });
        handles.push(handle);
    }

    // for (_, (tx, notify, counter, source_code, filter_condition)) in source_map.iter() {
    for (_, (_, rx, notify, counter, source_code, filter_condition)) in source_map.iter() {
        for _ in 0..counter.load(Ordering::SeqCst) {
            let rx = rx.clone();
            // let rx = tx.subscribe();
            println!("rx subscribed to tx {:?}", rx);
            let notify = notify.clone();
            let counter = counter.clone();
            let source_code = source_code.clone();
            let filter_condition = filter_condition.clone();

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
        // let csv = sources::dataframe_from_csv(&path).await.unwrap();
        // println!("\nCSV: \n{:?}", csv);
        debug!("\nFilter: \n{:?}", source.format.filter);
        // Add parsing of current message
        // replace creation of vertex with a call to create_vertex
        // create_vertex is responsible for removing any vertex subnode from current node)`
        // let re: Regex = Regex::new(r"\+\s?@(\w*)\s*").unwrap();
        // source.format.load = re.replace_all(&source.format.load, "create_vertex(.$1)").to_string();

        // replace `+ @->in_genre->@genre` by a call to create_edges
        // create_edges("@->in_genre->@genre", .) which would end up running
        // RELATE .id->in_genre->.genre.id CONTENT {"id": [.id, .genre.id]}
        // create_edges("@->@in_genre->@genre", .) which would end up running
        // RELATE .id->in_genre->.genre.id CONTENT @in_genre
        // replace `+ @movie<-acted_in<-@person->played->@<-has_role<-@movie` by a call to create_edges
        // create_edges("@movie<-acted_in<-@person->played->@<-has_role<-@movie", .) which would end up running
        // RELATE .movie.id<-acted_in<-.person.id;
        // RELATE .person.id->played->.id;
        // RELATE .id<-has_role<-person.id;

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
