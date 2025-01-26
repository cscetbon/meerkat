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
    #[arg(long, default_value = "mem://")]
    pub db_url: String,
    #[arg(long, default_value = "myns")]
    pub db_ns: Option<String>,
    #[arg(long, default_value = "mydb")]
    pub db_name: Option<String>,
    #[arg(long, default_value = None)]
    pub db_user: Option<String>,
    #[arg(long, default_value = None)]
    pub db_password: Option<String>,
}

fn default_config_path() -> String {
    ["meerkat.yaml", "meerkat.yml"]
        .iter()
        .find(|p| Path::new(p).exists())
        .unwrap_or(&"")
        .to_string()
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
