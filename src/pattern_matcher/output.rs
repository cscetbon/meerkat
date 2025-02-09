#[derive(Debug, Clone)]
pub struct OutputMapping {
    pub alias: String,
    pub fields: Vec<(String, String)>,
}
