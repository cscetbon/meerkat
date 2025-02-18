#[derive(Debug, Clone, PartialEq)]
pub struct OutputMapping {
    pub alias: String,
    pub fields: Vec<(String, String)>,
}
