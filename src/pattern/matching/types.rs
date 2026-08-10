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
    pub direction: Direction,
    pub v2_alias_info: AliasInfo,
    pub v2_table: String,
    pub v2_filter: Option<String>,
}

impl EdgePattern {
    /// Whether `table` is one of this pattern's accepted edge types — either
    /// the wildcard, or any of the listed alternatives (a single-type
    /// pattern's `edge_alternatives` holds exactly `[edge]`).
    pub fn accepts_edge_table(&self, table: &str) -> bool {
        self.is_wildcard || self.edge_alternatives.iter().any(|e| e == table)
    }

    /// SurrealQL graph-traversal hop syntax for this pattern's edge type(s):
    /// a bare table name for a single type or the wildcard `?`, or
    /// `(a, b, ...)` when multiple alternatives share one hop.
    pub fn edge_hop(&self) -> String {
        match self.edge_alternatives.len() {
            0 | 1 => self.edge.clone(),
            _ => format!("({})", self.edge_alternatives.join(", ")),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct VertexPattern {
    pub alias: String,
    pub table: String,
    pub filter: Option<String>,
}
