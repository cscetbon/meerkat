use chrono::{DateTime, Utc};
use surrealdb::RecordId;

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
pub struct Patch {
    pub value: Edge,
}

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
pub struct Edge {
    pub id: RecordId,
    pub r#in: RecordId,
    pub out: RecordId,
    pub timestamp: DateTime<Utc>,
}

pub enum MatchType {
    PreUpdate(DateTime<Utc>),
    PostUpdate(DateTime<Utc>),
}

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

impl EdgePattern {
    pub fn new(
        v1_alias: Option<String>,
        v1_table: String,
        edge: String,
        conditions: Option<String>,
        direction: Direction,
        v2_alias: Option<String>,
        v2_table: String,
    ) -> Result<Self, String> {
        if v1_alias.is_none() && v2_alias.is_none() {
            return Err("at least one alias must be provided".to_string());
        }

        Ok(EdgePattern {
            v1_alias_info: AliasInfo {
                alias: v1_alias,
                in_cache: false,
            },
            v1_table,
            edge,
            conditions,
            direction,
            v2_alias_info: AliasInfo {
                alias: v2_alias,
                in_cache: false,
            },
            v2_table,
        })
    }

    pub fn with_reversed_direction(&self) -> EdgePattern {
        let mut new_pattern = self.clone();
        new_pattern.direction = match self.direction {
            Direction::Left => Direction::Right,
            Direction::Right => Direction::Left,
        };

        std::mem::swap(
            &mut new_pattern.v1_alias_info,
            &mut new_pattern.v2_alias_info,
        );
        std::mem::swap(&mut new_pattern.v1_table, &mut new_pattern.v2_table);

        new_pattern
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pattern {
    Edge(EdgePattern),
}
