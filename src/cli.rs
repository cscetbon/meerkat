use serde::{Deserialize, Serialize};
use std::path::Path;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
pub struct Cli {
    #[arg(short, long, default_value_t = default_config_path())]
    pub config: String,
    #[arg(long)]
    pub variable: Vec<String>,
}

fn default_config_path() -> String {
    if Path::new("meerkat.yaml").exists() {
        "meerkat.yaml".to_string()
    } else if Path::new("meerkat.yml").exists() {
        "meerkat.yml".to_string()
    } else {
        "".to_string()
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Config {
    pub sources: Vec<Source>,
    pub patterns: Vec<Pattern>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Source {
    pub r#type: String,
    pub path: String,
    pub format: Format,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Format {
    pub filter: Option<String>,
    pub load: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Pattern {
    pub r#match: String,
}