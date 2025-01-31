use std::collections::HashMap;

use lazy_static::lazy_static;
use regex::Regex;
use serde::Deserialize;
use surrealdb::engine::any::Any;
use surrealdb::Surreal;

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
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Event {
    Edge {
        id: String,
        r#in: String,
        out: String,
        timestamp: String,
        #[serde(flatten)]
        extra: HashMap<String, serde_json::Value>,
    },
    Vertex {
        id: String,
        timestamp: String,
        #[serde(flatten)]
        extra: HashMap<String, serde_json::Value>,
    },
}

#[derive(Debug, Clone)]
enum Direction {
    Left,
    Right,
}

#[derive(Debug, Clone)]
struct VertexPattern {
    alias: Option<String>,
    table: Option<String>,
    conditions: Option<String>,
}

impl VertexPattern {
    fn new(alias: Option<String>, table: Option<String>, conditions: Option<String>) -> Self {
        VertexPattern {
            alias,
            table,
            conditions,
        }
    }
}

// TODO: there is at least an alias or a table. It there is an alias but not table then the table is figured out automagically
#[derive(Debug, Clone)]
struct EdgePattern {
    v1_alias: Option<String>,
    v1_table: String,
    edge: String,
    conditions: Option<String>,
    direction: Direction,
    v2_alias: Option<String>,
    v2_table: String,
}

#[derive(Debug, Clone)]
enum Pattern {
    Vertex(VertexPattern),
    Edge(EdgePattern),
}

impl EdgePattern {
    fn with_reversed_direction(&self) -> EdgePattern {
        let mut new_pattern = self.clone();
        new_pattern.direction = match self.direction {
            Direction::Left => Direction::Right,
            Direction::Right => Direction::Left,
        };

        std::mem::swap(&mut new_pattern.v1_alias, &mut new_pattern.v2_alias);
        std::mem::swap(&mut new_pattern.v1_table, &mut new_pattern.v2_table);

        new_pattern
    }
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
            v1_alias: Some("u".to_string()),
            v1_table: "user".to_string(),
            edge: "has_rated".to_string(),
            conditions: Some("where rating >= 4".to_string()),
            direction: Direction::Right,
            v2_alias: Some("m".to_string()),
            v2_table: "movie".to_string(),
        }));
        patterns.push(Pattern::Edge(EdgePattern {
            v1_alias: Some("p".to_string()),
            v1_table: "person".to_string(),
            edge: "acted_in".to_string(),
            conditions: None,
            direction: Direction::Left,
            v2_alias: Some("m".to_string()),
            v2_table: "movie".to_string(),
        }));
        patterns.push(Pattern::Edge(EdgePattern {
            v1_alias: Some("p".to_string()),
            v1_table: "person".to_string(),
            edge: "directed".to_string(),
            conditions: None,
            direction: Direction::Right,
            v2_alias: Some("m".to_string()),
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

    pub fn match_event(&self, event: &Event) -> Option<Vec<(String, String)>> {
        let mut alias_map = HashMap::new();
        let mut queries_before = Vec::new();
        let mut queries_after = Vec::new();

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

            Example of an event for a vertex
            {
                id: person:13,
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
        match &event {
            Event::Edge {
                id,
                r#in,
                out,
                timestamp,
                extra,
            } => {
                for pattern in &self.patterns {
                    if let Pattern::Edge(edge_pattern) = pattern {
                        if !id.contains(&edge_pattern.edge) {
                            continue;
                        }
                        match edge_pattern.direction {
                            Direction::Right => {
                                if r#in.contains(&edge_pattern.v1_table)
                                    && out.contains(&edge_pattern.v2_table)
                                {
                                    alias_map.insert(
                                        edge_pattern.v1_alias.clone().unwrap(),
                                        r#in.clone(),
                                    );
                                    alias_map.insert(edge_pattern.v2_alias.clone(), out.clone());
                                    break;
                                }
                            }
                            Direction::Left => {
                                if r#in.contains(&edge_pattern.v2_table)
                                    && out.contains(&edge_pattern.v1_table)
                                {
                                    alias_map.insert(edge_pattern.v2_alias.clone(), r#in.clone());
                                    alias_map.insert(
                                        edge_pattern.v1_alias.clone().unwrap(),
                                        out.clone(),
                                    );
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Event::Vertex {
                id,
                timestamp,
                extra,
            } => {
                for pattern in &self.patterns {
                    if let Pattern::Vertex(vertex_pattern) = pattern {
                        if id.contains(&vertex_pattern.table.clone().unwrap())
                            || id.contains(&vertex_pattern.alias.clone().unwrap())
                        {
                            alias_map.insert(vertex_pattern.alias.clone().unwrap(), id.clone());
                            break;
                        }
                    }
                }
            }
        }

        if alias_map.is_empty() {
            return None;
        }

        // Step 2: Rewrite other patterns that depend on any of those vertices
        for pattern in &self.patterns {
            if alias_map.contains_key(&pattern.v1_alias.clone().unwrap())
                || alias_map.contains_key(&pattern.v2_alias.clone())
            {
                let mut new_pattern = pattern.clone();
                if alias_map.contains_key(&pattern.v1_alias.clone().unwrap()) {
                    new_pattern.v1_alias =
                        Some(alias_map[&pattern.v1_alias.clone().unwrap()].clone());
                }
                if alias_map.contains_key(&pattern.v2_alias.clone()) {
                    new_pattern.v2_alias = alias_map[&pattern.v2_alias.clone()].clone();
                }

                let query_before = format!(
                    "SELECT <-( {} where timestamp < {} )<-{} as {} FROM {}:{}",
                    new_pattern.edge,
                    timestamp,
                    new_pattern.v2_table,
                    new_pattern.v2_alias,
                    new_pattern
                        .v1_table
                        .as_ref()
                        .unwrap_or(&new_pattern.v1_alias.clone().unwrap()),
                    event.out
                );
                let query_after = format!(
                    "SELECT <-( {} where timestamp <= {} )<-{} as {} FROM {}:{}",
                    new_pattern.edge,
                    timestamp,
                    new_pattern.v2_table,
                    new_pattern.v2_alias,
                    new_pattern
                        .v1_table
                        .as_ref()
                        .unwrap_or(&new_pattern.v1_alias.clone().unwrap()),
                    event.out
                );
                queries_before.push(query_before);
                queries_after.push(query_after);
            }
        }

        // Step 3: Run the queries to get the other values before and after the event timestamp
        let results_before = self.run_queries(&queries_before);
        let results_after = self.run_queries(&queries_after);

        // Step 4: Compare the results to find new matches
        let mut matches = Vec::new();
        for (alias, value) in &alias_map {
            matches.push((alias.clone(), value.clone()));
        }

        for result in results_after {
            if !results_before.contains(&result) {
                matches.push(result);
            }
        }

        if matches.is_empty() {
            None
        } else {
            Some(matches)
        }
    }

    fn run_queries(&self, queries: &Vec<String>) -> Vec<(String, String)> {
        // Implement the logic to run the queries and return the results
        // For now, we'll return an empty vector as a placeholder
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pattern_matcher_constructor_basic() {
        let input = "/edge1->edge2/ -> output1 as var1, output2 as var2";
        let pattern_matcher = PatternMatcher::new(input);

        assert_eq!(pattern_matcher.patterns.len(), 2);
        assert_eq!(pattern_matcher.outputs.len(), 2);
    }

    #[test]
    fn test_pattern_matcher_constructor_with_conditions() {
        let input =
            "/edge1->(has_rated where score >= 4)->edge2/ -> output1 as var1, output2 as var2";
        let pattern_matcher = PatternMatcher::new(input);

        assert_eq!(pattern_matcher.patterns.len(), 2);
        assert_eq!(pattern_matcher.outputs.len(), 2);
    }

    #[test]
    fn test_pattern_matcher_constructor_empty_input() {
        let input = "/ / -> ";
        let pattern_matcher = PatternMatcher::new(input);

        assert_eq!(pattern_matcher.patterns.len(), 0);
        assert_eq!(pattern_matcher.outputs.len(), 0);
    }

    #[test]
    fn test_pattern_matcher_constructor_single_pattern() {
        let input = "/edge1/ -> output1 as var1";
        let result = std::panic::catch_unwind(|| PatternMatcher::new(input));

        assert!(result.is_err(), "Expected PatternMatcher::new to panic");
    }

    #[test]
    fn test_pattern_matcher_constructor_multiple_patterns() {
        let input = "/edge1->edge2->edge3/ -> output1 as var1, output2 as var2, output3 as var3";
        let pattern_matcher = PatternMatcher::new(input);

        assert_eq!(pattern_matcher.patterns.len(), 3);
        assert_eq!(pattern_matcher.outputs.len(), 3);
    }
}
