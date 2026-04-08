#[derive(Debug, Clone, PartialEq)]
pub enum Direction {
    Left,
    Right,
}

impl ToString for Direction {
    fn to_string(&self) -> String {
        match self {
            Direction::Left => "<-".to_string(),
            Direction::Right => "->".to_string(),
        }
    }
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
    pub edge: String,
    pub conditions: Option<String>,
    pub direction: Direction,
    pub v2_alias_info: AliasInfo,
    pub v2_table: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pattern {
    Edge(EdgePattern),
}
