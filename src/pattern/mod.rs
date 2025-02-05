use std::collections::{HashMap, HashSet};

use lazy_static::lazy_static;
use log::{debug, warn};
use regex::Regex;
use serde::Deserialize;
use surrealdb::engine::any::Any;
use surrealdb::sql::Value;
use surrealdb::Surreal;
// use surrealdb::{Surreal, Value};

lazy_static! {
    static ref RE_EDGES_PATTERN: Regex = Regex::new(r#"
        ( ((?<fromAlias>\w+):)? (?<fromTable>\w+) ) # From table
        (
            \s?(->|<-)\s? # direction
            (((?<toAlias>\w+):)?(\w+)|\((\w+:)?\w+\swhere\s[^)]+\))\s?(->|<-)\s?((\w+:)?\w+)
        )+ # repeat n times
    "#).unwrap();
    static ref RE_EDGES_CREATION: Regex = Regex::new(r"(@\w+|@|\w+)").unwrap();
    // static ref RE_ = Regex::new(r"->|<-").unwrap();
}

/*
    Example of an event:
    {
        id: directed:9qneextk5eaybx4q606u,
        in: person:13,
        out: movie:3,
        timestamp: d'2025-01-20T01:12:50.665Z'
    }
*/

// Is derived from Notification<Value>, extracting what is needed here
#[derive(Debug, Deserialize)]
enum Event {
    Edge {
        id: Value,
        r#in: Value,
        out: Value,
        timestamp: Value,
    },
}

#[derive(Debug, Clone)]
enum Direction {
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
struct AliasInfo {
    alias: Option<String>,
    in_cache: bool,
}

// TODO: If there is an alias but not table then the table is figured out automagically
#[derive(Debug, Clone)]
struct EdgePattern {
    v1_alias_info: AliasInfo,
    v1_table: String,
    edge: String,
    conditions: Option<String>,
    direction: Direction,
    v2_alias_info: AliasInfo,
    v2_table: String,
}

impl EdgePattern {
    fn new(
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

    fn with_reversed_direction(&self) -> EdgePattern {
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
enum Pattern {
    Edge(EdgePattern),
}

#[derive(Debug, Clone)]
struct ActionPattern {
    from_alias: String,
    edge: String,
    direction: Direction,
    to_alias: String,
}

#[derive(Debug, Clone)]
struct OutputMapping {
    alias: String,
    fields: Vec<(String, String)>,
}

pub struct PatternMatcher {
    patterns: Vec<Pattern>,
    actions: Vec<ActionPattern>,
    outputs: Vec<OutputMapping>,
    db: Surreal<Any>,
}

enum MatchType {
    PreUpdate(Value),
    PostUpdate(Value),
}

impl PatternMatcher {
    fn new(input: &str, db: Surreal<Any>) -> Self {
        println!("input: {}", input);
        let mut patterns: Vec<Pattern> = Vec::new();
        let mut actions: Vec<ActionPattern> = Vec::new();
        let mut outputs: Vec<OutputMapping> = Vec::new();

        /*
            No parsing for now
            if from/to doesn't use format alias:table we check if its value is a known alias otherwise it's a table
            edges don't use aliases
        */
        /*
            u:user->(has_rated where rating >= 4)->m:movie
            m:movie<-acted_in<-p:person
            p:person->directed->m
        */
        patterns.push(Pattern::Edge(EdgePattern {
            v1_alias_info: AliasInfo {
                alias: Some("u".to_string()),
                in_cache: false,
            },
            v1_table: "user".to_string(),
            edge: "has_rated".to_string(),
            conditions: Some("where rating >= 4".to_string()),
            direction: Direction::Right,
            v2_alias_info: AliasInfo {
                alias: Some("m".to_string()),
                in_cache: false,
            },
            v2_table: "movie".to_string(),
        }));
        patterns.push(Pattern::Edge(EdgePattern {
            v1_alias_info: AliasInfo {
                alias: Some("p".to_string()),
                in_cache: false,
            },
            v1_table: "person".to_string(),
            edge: "acted_in".to_string(),
            conditions: None,
            direction: Direction::Left,
            v2_alias_info: AliasInfo {
                alias: Some("m".to_string()),
                in_cache: false,
            },
            v2_table: "movie".to_string(),
        }));
        patterns.push(Pattern::Edge(EdgePattern {
            v1_alias_info: AliasInfo {
                alias: Some("p".to_string()),
                in_cache: false,
            },
            v1_table: "person".to_string(),
            edge: "directed".to_string(),
            conditions: None,
            direction: Direction::Right,
            v2_alias_info: AliasInfo {
                alias: Some("m".to_string()),
                in_cache: false,
            },
            //TODO:  if not set it is automatically figured out during setup
            v2_table: "movie".to_string(),
        }));

        // actions start with a + and only use aliases
        /*
            + p->acted_and_directed->m
            + m->highly_rated_by->u
        */
        actions.push(ActionPattern {
            from_alias: "p".to_string(),
            edge: "acted_and_directed".to_string(),
            direction: Direction::Right,
            to_alias: "m".to_string(),
        });
        actions.push(ActionPattern {
            from_alias: "m".to_string(),
            edge: "highly_rated_by".to_string(),
            direction: Direction::Right,
            to_alias: "u".to_string(),
        });

        // Aliases are IDs and we group outputs by their ID
        /*
            -> m as movieId, m.title as movie, p as personId, p.name as actor
        */
        outputs.push(OutputMapping {
            alias: "m".to_string(),
            fields: vec![
                ("id".to_string(), "movieId".to_string()),
                ("title".to_string(), "movie".to_string()),
            ],
        });
        outputs.push(OutputMapping {
            alias: "p".to_string(),
            fields: vec![
                ("id".to_string(), "personId".to_string()),
                ("name".to_string(), "actor".to_string()),
            ],
        });

        PatternMatcher {
            patterns,
            actions,
            outputs,
            db,
        }
    }

    /*
        This function is used to order the patterns based on the alias_map
        If the alias_map contains only the alias of the first vertex of the edge then the edge is ordered first
        If the alias_map contains only the alias of the second vertex of the edge then the edge is ordered last
        If the alias_map contains the aliases of both vertices of the edge then the edge is not modified
    */
    fn order_patterns(
        patterns: &Vec<EdgePattern>,
        alias_map: &HashMap<Value, Value>,
    ) -> Vec<EdgePattern> {
        let mut ordered_patterns = Vec::new();

        for edge_pattern in patterns {
            let mut new_pattern = edge_pattern.clone();
            let mut v1_alias_is_none = false;

            if let Some(v1_alias) = &edge_pattern.v1_alias_info.alias {
                if alias_map.contains_key(&Value::from(v1_alias.clone())) {
                    new_pattern.v1_alias_info.in_cache = true;
                }
            } else {
                v1_alias_is_none = true;
            }

            if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
                if alias_map.contains_key(&Value::from(v2_alias.clone())) {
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

    fn get_alias_value_from_cache<'a>(
        alias_map: &'a HashMap<Value, Value>,
        alias: String,
    ) -> &'a Value {
        alias_map.get(&Value::from(alias)).unwrap()
    }

    async fn is_valid(&self, query: String) -> Option<bool> {
        let mut result = self.db.query(query).await.ok()?;
        Some(result.take::<Option<bool>>(0).ok()?.unwrap_or(false))
    }

    async fn match_edges(
        &self,
        patterns: &Vec<EdgePattern>,
        alias_map: HashMap<Value, Value>,
        update_type: MatchType,
        matched_index: usize,
    ) -> Option<HashMap<Value, Value>> {
        if patterns.is_empty() {
            return None;
        }
        debug!("matched_index: {:?}", matched_index);
        let original_alias_map = alias_map.clone();
        let mut alias_map = alias_map.clone();

        let (cmp, timestamp) = match update_type {
            MatchType::PreUpdate(timestamp) => ("<", timestamp),
            MatchType::PostUpdate(timestamp) => ("<=", timestamp),
        };

        let mut patterns_to_process = patterns.clone();

        let matched_pattern = patterns_to_process.swap_remove(matched_index);

        if cmp == "<" {
            let direction = matched_pattern.direction.to_string();
            let query = format!(
                "{}{direction}({} where timestamp {cmp} {timestamp}){direction}{} contains {}",
                alias_map.get(&Value::from(matched_pattern.v1_alias_info.alias.clone()))?,
                matched_pattern.edge,
                matched_pattern.v2_table,
                alias_map.get(&Value::from(matched_pattern.v2_alias_info.alias.clone()))?,
            );
            let mut result = self.db.query(query).await.ok()?;
            if !result.take::<Option<bool>>(0).ok()?.unwrap_or(false) {
                return None;
            }
        }

        let mut no_more_work = false;

        loop {
            if patterns_to_process.is_empty() {
                break;
            }
            if no_more_work {
                // last iteration didn't do anything
                return None;
            }
            no_more_work = true;
            // sort patterns based on known aliases. if an alias is known then we would at least have v1 set
            patterns_to_process = Self::order_patterns(&patterns_to_process, &alias_map);
            let mut remaining_patterns = Vec::new();
            let mut collected_alias_map = HashMap::new();

            for edge_pattern in patterns_to_process.iter() {
                let new_pattern = edge_pattern.clone();
                let direction = new_pattern.direction.to_string();

                let mut grouped_patterns: HashMap<
                    (String, Option<String>, String),
                    Vec<EdgePattern>,
                > = HashMap::new();

                if edge_pattern.v1_alias_info.in_cache {
                    no_more_work = false;
                    let v1_alias = edge_pattern.v1_alias_info.alias.clone().unwrap();

                    if edge_pattern.v2_alias_info.in_cache {
                        // Not sure when this guy should be triggered
                        // It should happen for the current event but we already took care earlier
                        warn!("we got both v1 and v2 aliases in cache!");
                        let v2_alias = edge_pattern.v2_alias_info.alias.clone().unwrap();
                        let v1 = Self::get_alias_value_from_cache(&alias_map, v1_alias.clone());
                        let v2 = Self::get_alias_value_from_cache(&alias_map, v2_alias.clone());

                        let query = format!(
                            "{}{direction}({} where timestamp {cmp} {timestamp}){direction}{} contains {}",
                            v1, edge_pattern.edge, edge_pattern.v2_table, v2,
                        );

                        if !self.is_valid(query).await? {
                            dbg!(format!("(v1({v1}), v2({v2})) is not valid"));
                            return None;
                        }
                        continue;
                    } else {
                        let key = (
                            v1_alias.clone(),
                            edge_pattern.v2_alias_info.alias.clone(),
                            edge_pattern.v2_table.clone(),
                        );
                        grouped_patterns
                            .entry(key)
                            .or_insert_with(Vec::new)
                            .push(new_pattern);

                        for (key, group) in grouped_patterns {
                            let (v1_alias, v2_alias_info, v2_table) = key;
                            let v1 = Self::get_alias_value_from_cache(&alias_map, v1_alias.clone());

                            match v2_alias_info {
                                Some(v2_alias) => {
                                    let queries: Vec<String> = group.iter().map(|pattern| {
                                        format!(
                                            "{}{direction}({} where timestamp {cmp} {timestamp}){direction}{}",
                                            v1, pattern.edge, v2_table
                                        )
                                    }).collect();

                                    let mut results = HashSet::new();
                                    for query in queries {
                                        let mut result = self.db.query(query).await.ok()?;
                                        let v: Vec<Value> = result.take(0).ok()?;
                                        results.extend(v.into_iter());
                                    }

                                    if let Value::Array(a) = collected_alias_map
                                        .entry(Value::from(v2_alias.clone()))
                                        .or_insert_with(|| Value::from(Vec::<Value>::new()))
                                    {
                                        if !a.is_empty() {
                                            *a = a
                                                .iter()
                                                .cloned()
                                                .filter(|item| results.contains(item))
                                                .collect::<Vec<_>>()
                                                .into();
                                        } else {
                                            let intersection =
                                                results.into_iter().collect::<Vec<_>>();
                                            a.extend(intersection);
                                        }
                                    }
                                }
                                None => {
                                    let query = format!(
                                        "{}{direction}({} where timestamp {cmp} {timestamp}){direction}{} != []",
                                        v1, edge_pattern.edge, v2_table,
                                    );

                                    if !self.is_valid(query).await? {
                                        dbg!(format!("(v1{v1}, None) is not valid"));
                                        return None;
                                    }
                                }
                            }
                        }
                    }
                } else {
                    remaining_patterns.push(new_pattern);
                    continue;
                }
            }
            alias_map.extend(collected_alias_map.clone());
        }
        Some(HashMap::new())
    }

    pub async fn match_event(&self, event: &Event) -> Option<Vec<(String, String)>> {
        // Events are received by live query or other process

        /*
            Example of an event for an edge
            {
                id: directed:9qneextk5eaybx4q606u,
                in: person:13,
                out: movie:3,
                timestamp: d'2025-01-20T01:12:50.665Z',
                ...
            }
        */

        /*
            u:user->(has_rated where rating >= 4)->m:movie
            m:movie<-acted_in<-p:person
            p:person->directed->m:movie
        */

        // Step 1: Match the event against the patterns to find the initial match
        let mut alias_map: HashMap<Value, Value> = HashMap::new();
        let matched_index = Self::get_matched_pattern_index_and_store_aliases(
            &event,
            &self.patterns,
            &mut alias_map,
        )
        .expect("we should have a match");

        let mut patterns = self.patterns.clone();
        let edge_patterns: Vec<EdgePattern> = patterns
            .iter()
            .filter_map(|pattern| match pattern {
                Pattern::Edge(edge_pattern) => Some(edge_pattern.clone()),
                _ => None,
            })
            .collect();

        let Event::Edge { timestamp, .. } = event;
        let pre_update_matches = self
            .match_edges(
                &mut edge_patterns.clone(),
                alias_map.clone(),
                MatchType::PreUpdate(Value::from(timestamp.clone())),
                matched_index,
            )
            .await?;
        let post_update_matches = self
            .match_edges(
                &mut edge_patterns,
                alias_map.clone(),
                MatchType::PostUpdate(Value::from(timestamp.clone())),
                matched_index,
            )
            .await?;

        // Step 4: Compare the results to find new matches
        let mut new_matches = Vec::new();

        for (alias, pre_value) in &pre_update_matches {
            if let Some(post_value) = post_update_matches.get(alias) {
                if pre_value != post_value {
                    let mut record = HashMap::new();
                    record.insert(alias.clone(), pre_value.clone());
                    new_matches.push(record);
                }
            }
        }

        if new_matches.is_empty() {
            None
        } else {
            Some(new_matches)
        }
    }

    fn get_matched_pattern_index_and_store_aliases(
        event: &Event,
        patterns: &[Pattern],
        alias_map: &mut HashMap<Value, Value>,
    ) -> Option<usize> {
        match &event {
            Event::Edge { id, r#in, out, .. } => patterns.iter().position(|pattern| {
                let Pattern::Edge(edge_pattern) = pattern;
                if id.to_string().contains(&edge_pattern.edge) {
                    match edge_pattern.direction {
                        Direction::Right => {
                            if r#in == &Value::from(edge_pattern.v1_table.clone())
                                && out == &Value::from(edge_pattern.v2_table.clone())
                            {
                                if let Some(v1_alias) = &edge_pattern.v1_alias_info.alias {
                                    alias_map
                                        .insert(Value::from(v1_alias.clone()), r#in.clone().into());
                                }
                                if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
                                    alias_map
                                        .insert(Value::from(v2_alias.clone()), out.clone().into());
                                }
                                return true;
                            }
                        }
                        Direction::Left => {
                            if r#in == &Value::from(edge_pattern.v2_table.clone())
                                && out == &Value::from(edge_pattern.v1_table.clone())
                            {
                                if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
                                    alias_map
                                        .insert(Value::from(v2_alias.clone()), r#in.clone().into());
                                }
                                if let Some(v1_alias) = &edge_pattern.v1_alias_info.alias {
                                    alias_map
                                        .insert(Value::from(v1_alias.clone()), out.clone().into());
                                }
                                return true;
                            }
                        }
                    }
                }
                false
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use surrealdb::engine::any::Any;
    use surrealdb::Surreal;

    fn create_test_db() -> Surreal<Any> {
        // Create a mock or in-memory instance of SurrealDB for testing
        Surreal::init()
    }

    #[test]
    fn test_pattern_matcher_constructor_basic() {
        let input = "/edge1->edge2/ -> output1 as var1, output2 as var2";
        let db = create_test_db();
        let pattern_matcher = PatternMatcher::new(input, db);

        assert_eq!(pattern_matcher.patterns.len(), 2);
        assert_eq!(pattern_matcher.outputs.len(), 2);
    }

    #[test]
    fn test_pattern_matcher_constructor_with_conditions() {
        let input =
            "/edge1->(has_rated where score >= 4)->edge2/ -> output1 as var1, output2 as var2";
        let db = create_test_db();
        let pattern_matcher = PatternMatcher::new(input, db);

        assert_eq!(pattern_matcher.patterns.len(), 2);
        assert_eq!(pattern_matcher.outputs.len(), 2);
    }

    #[test]
    fn test_pattern_matcher_constructor_empty_input() {
        let input = "/ / -> ";
        let db = create_test_db();
        let pattern_matcher = PatternMatcher::new(input, db);

        assert_eq!(pattern_matcher.patterns.len(), 0);
        assert_eq!(pattern_matcher.outputs.len(), 0);
    }

    #[test]
    fn test_pattern_matcher_constructor_single_pattern() {
        let input = "/edge1/ -> output1 as var1";
        let db = create_test_db();
        let result = std::panic::catch_unwind(|| PatternMatcher::new(input, db));

        assert!(result.is_err(), "Expected PatternMatcher::new to panic");
    }

    #[test]
    fn test_pattern_matcher_constructor_multiple_patterns() {
        let input = "/edge1->edge2->edge3/ -> output1 as var1, output2 as var2, output3 as var3";
        let db = create_test_db();
        let pattern_matcher = PatternMatcher::new(input, db);

        assert_eq!(pattern_matcher.patterns.len(), 3);
        assert_eq!(pattern_matcher.outputs.len(), 3);
    }
}
