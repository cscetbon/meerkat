#[derive(Debug, Clone, PartialEq)]
pub enum Direction {
    Left,
    Right,
}

impl From<String> for Direction {
    fn from(s: String) -> Self {
        match s.as_str() {
            "<-" => Direction::Left,
            "->" => Direction::Right,
            _ => panic!("Invalid direction"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AliasInfo {
    pub alias: Option<String>,
    pub in_cache: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgePattern {
    pub v1_alias_info: AliasInfo,
    pub v1_table: String,
    pub v1_filter: Option<String>,
    pub edge: String,
    pub edge_alternatives: Vec<String>,
    pub is_wildcard: bool,
    pub edge_filter: Option<String>,
    pub conditions: Option<String>,
    pub direction: Direction,
    pub v2_alias_info: AliasInfo,
    pub v2_table: String,
    pub v2_filter: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VertexPattern {
    pub alias: String,
    pub table: String,
    pub filter: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
#[allow(dead_code)]
pub enum Pattern {
    Edge(EdgePattern),
    Vertex(VertexPattern),
}
