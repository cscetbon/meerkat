use crate::prelude::*;
use dirs;
use log::debug;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{broadcast, Notify};

mod cli;
// mod graph;
mod ingest;
mod prelude;
mod sources;
mod utils;
use regex::Regex;

async fn scrape_source_data(path: String, tx: broadcast::Sender<String>, notify: Arc<Notify>) {
    // Wait until all subscribers are ready (i.e., Notify is triggered)
    notify.notified().await;
    loop {
        println!("Current path: {}", path);
        let message = "something".to_string();
        let _ = tx.send(message); // We don't care about errors here for now
    }
}

fn process_message(message: String) {
    println!("Received message: {}", message);
}

async fn load_data(
    mut rx: broadcast::Receiver<String>,
    notify: Arc<Notify>,
    counter: Arc<AtomicUsize>,
) {
    // Decrement the counter when a subscriber finishes
    if counter.fetch_sub(1, Ordering::SeqCst) == 1 {
        // If the counter reaches 0, notify the ingestion task
        notify.notify_one();
    }
    loop {
        match rx.recv().await {
            Ok(message) => {
                process_message(message);
            }
            Err(_) => break, // Exit the loop if the channel is closed
        }
    }
}

#[tokio::main]
async fn main() {
    env_logger::init();

    let cli = Cli::parse();
    if cli.config.is_empty() {
        eprintln!(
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

    let mut variables = HashMap::new();
    for var in &cli.variable {
        let parts: Vec<&str> = var.split('=').collect();
        if parts.len() == 2 {
            variables.insert(format!("${}", parts[0]), parts[1].to_string());
        }
    }

    debug!("\nVariables: \n{:?}", variables);
    debug!("\nConfig: \n{:?}", config);

    let re_vertex: Regex = Regex::new(r"^\s*\+\s*([^<->]+)$").unwrap();
    let re_edges: Regex = Regex::new(r"^\s*\+\s*(.*[<->].*)$").unwrap();
    let re_filter_attribute = Regex::new(r"\.(\w+)").unwrap();

    let mut source_map: HashMap<
        String,
        (broadcast::Sender<String>, Arc<Notify>, Arc<AtomicUsize>),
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
        let mut load_content = "msg = parse_json!(\"message\")".to_string();
        if let Some(filter_condition) = &source.format.filter {
            let filter_code = format!(
                "if !({}) {{ abort }}",
                re_filter_attribute.replace_all(filter_condition, "msg.$1")
            );
            load_content.push_str(&format!("\n{filter_code}"));
        }
        load_content.push_str(&format!("\n{}", source.format.load));
        source.format.load = load_content
            .lines()
            .map(|line| {
                let line = re_vertex
                    .replace_all(line, "create_vertex(\"$1\")")
                    .to_string();
                re_edges
                    .replace_all(&line, "create_edges(\"$1\")")
                    .to_string()
            })
            .collect::<Vec<String>>()
            .join("\n");

        let (tx, _) = broadcast::channel(100);
        if let Some((_, _, counter)) = source_map.get_mut(&source.path) {
            counter.fetch_add(1, Ordering::SeqCst);
        } else {
            let notify = Arc::new(Notify::new());
            source_map.insert(
                source.path.clone(),
                (tx.clone(), notify.clone(), Arc::new(AtomicUsize::new(1))),
            );
        }
    }

    for (source_path, (tx, notify, _)) in source_map.iter() {
        let source_path = source_path.clone();
        let tx = tx.clone();
        let notify = notify.clone();
        // Spawn the ingestion task for each source
        tokio::spawn(async move {
            scrape_source_data(source_path, tx, notify).await;
        });
    }

    for (_, (tx, notify, counter)) in source_map.iter() {
        for _ in 0..counter.load(Ordering::SeqCst) {
            let rx = tx.subscribe();
            let notify = notify.clone();
            let counter = counter.clone();

            // Spawn a subscriber task for each source
            tokio::spawn(async move {
                load_data(rx, notify, counter).await;
            });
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
}
