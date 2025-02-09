use std::collections::HashMap;
use surrealdb::sql::Value;

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone)]
pub struct AliasInfo {
    pub alias: Option<String>,
    pub in_cache: bool,
}

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone)]
pub enum Pattern {
    Edge(EdgePattern),
}

pub fn order_patterns(
    patterns: &Vec<EdgePattern>,
    aliases: &HashMap<String, Value>,
) -> Vec<EdgePattern> {
    let mut ordered_patterns = Vec::new();

    for edge_pattern in patterns {
        let mut new_pattern = edge_pattern.clone();
        let mut v1_alias_is_none = false;

        if let Some(v1_alias) = &edge_pattern.v1_alias_info.alias {
            if aliases.contains_key(&v1_alias.clone()) {
                new_pattern.v1_alias_info.in_cache = true;
            }
        } else {
            v1_alias_is_none = true;
        }

        if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
            if aliases.contains_key(&v2_alias.clone()) {
                new_pattern.v2_alias_info.in_cache = true;
            }
        }

        if (v1_alias_is_none || !new_pattern.v1_alias_info.in_cache)
            && new_pattern.v2_alias_info.in_cache
        {
            new_pattern = edge_pattern.with_reversed_direction();
        }

        ordered_patterns.push(new_pattern);
    }

    ordered_patterns
}
