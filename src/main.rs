use crate::prelude::*;
use dirs;
use log::{debug, error};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{broadcast, Notify};

mod cli;
mod graph;
mod ingest;
use ingest::CompiledProgram;
mod prelude;
mod sources;
mod utils;

async fn scrape_source_data(path: String, tx: broadcast::Sender<String>, notify: Arc<Notify>) {
    // Wait until all subscribers are ready (i.e., Notify is triggered)
    notify.notified().await;
    loop {
        // println!("Current path: {}", path);
        let message = "something".to_string();
        if tx.send(message).is_err() {
            error!("Failed to send message from {}", path);
        }
    }
}

async fn load_data(
    mut rx: broadcast::Receiver<String>,
    notify: Arc<Notify>,
    counter: Arc<AtomicUsize>,
    source_code: &str,
    filter_condition: Option<&str>,
) {
    // Decrement the counter when a subscriber finishes
    if counter.fetch_sub(1, Ordering::SeqCst) == 1 {
        // If the counter reaches 0, notify the ingestion task
        notify.notify_one();
    }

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

    while let Ok(message) = rx.recv().await {
        if let Err(e) = compiled_program.resolve(serde_json::Value::String(message)) {
            debug!("Error resolving message: {:?}", e);
        }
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

    let mut source_map: HashMap<
        String,
        (
            broadcast::Sender<String>,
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

        let (tx, _) = broadcast::channel(100);
        if let Some((_, _, counter, _, _)) = source_map.get_mut(&source.path) {
            counter.fetch_add(1, Ordering::SeqCst);
        } else {
            let notify = Arc::new(Notify::new());
            source_map.insert(
                source.path.clone(),
                (
                    tx.clone(),
                    notify.clone(),
                    Arc::new(AtomicUsize::new(1)),
                    load_content,
                    filter_condition,
                ),
            );
        }
    }

    for (source_path, (tx, notify, _, _, _)) in source_map.iter() {
        let source_path = source_path.clone();
        let tx = tx.clone();
        let notify = notify.clone();
        // Spawn the ingestion task for each source
        tokio::spawn(async move {
            scrape_source_data(source_path, tx, notify).await;
        });
    }

    for (_, (tx, notify, counter, source_code, filter_condition)) in source_map.iter() {
        for _ in 0..counter.load(Ordering::SeqCst) {
            let rx = tx.subscribe();
            let notify = notify.clone();
            let counter = counter.clone();
            let source_code = source_code.clone();
            let filter_condition = filter_condition.clone();

            // Spawn a subscriber task for each source
            tokio::spawn(async move {
                load_data(
                    rx,
                    notify,
                    counter,
                    &source_code,
                    filter_condition.as_deref(),
                )
                .await;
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
