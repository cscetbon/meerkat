use crate::prelude::*;
use std::collections::HashMap;
use dirs;

mod cli;
mod sources;
mod load;
mod prelude;
mod utils;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if cli.config.is_empty() {
        eprintln!("Error: config parameter is unset and no default config file found (meerkat.y[a]ml)");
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
    let config: Config = serde_yaml::from_str(&config_content_no_comments).expect("Unable to parse config file");

    let mut variables = HashMap::new();
    for var in &cli.variable {
        let parts: Vec<&str> = var.split('=').collect();
        if parts.len() == 2 {
            variables.insert(format!("${}", parts[0]), parts[1].to_string());
        }
    }

    // println!("\nSource: \n{:?}", config.sources);

    // println!("{:#?}", config);
    println!("\nVariables: \n{:?}", variables);

    for source in &config.sources {
        let mut path = source.path.clone();
        println!("\nPath: {}", path);
        if let Some(value) = variables.get(&path) {
            path = value.clone();
        }
        if path.starts_with("~") {
            if let Some(home_dir) = dirs::home_dir() {
            path = path.replacen("~", home_dir.to_str().unwrap(), 1);
            }
        }
        println!("\nPath replaced with: {}", path);
        // let csv = sources::dataframe_from_csv(&path).await.unwrap();
        // println!("\nCSV: \n{:?}", csv);
        println!("\nFilter: \n{:?}", source.format.filter);
        println!("\nLoad: \n{}", source.format.load);
    }

    for pattern in &config.patterns {
        println!("\nPattern: \n{}", pattern.r#match);
    }

}