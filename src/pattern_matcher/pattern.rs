use super::event::Event;
use super::matcher::Rule;
use super::utils::{
    calculate_full_paths, find_new_elements, get_matched_pattern_index_and_store_aliases,
};
use super::{action::ActionPattern, output::OutputMapping};
use crate::pattern_matcher::matcher;
use crate::pattern_matcher::utils::{Value, get_alias_value_from_cache, is_valid};
use crate::utils::get_relations;
use log::{debug, warn};
use pcre2::bytes::Regex;
use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::fmt;
use surrealdb::{RecordId, Surreal, engine::any::Any};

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

pub struct PatternMatcher {
    patterns: Vec<Pattern>,
    actions: Vec<ActionPattern>,
    outputs: Vec<OutputMapping>,
    db: Surreal<Any>,
}

enum MatchType {
    PreUpdate(chrono::DateTime<chrono::Utc>),
    PostUpdate(chrono::DateTime<chrono::Utc>),
}
#[derive(Debug)]
pub enum PatternMatcherError {
    RegexError(regex::Error),
    ParseError(String),
}

impl fmt::Display for PatternMatcherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PatternMatcherError::RegexError(e) => write!(f, "Regex error: {}", e),
            PatternMatcherError::ParseError(e) => write!(f, "Parse error: {}", e),
        }
    }
}

impl Error for PatternMatcherError {}

impl From<regex::Error> for PatternMatcherError {
    fn from(err: regex::Error) -> PatternMatcherError {
        PatternMatcherError::RegexError(err)
    }
}

impl PatternMatcher {
    fn new(input: &str, db: Surreal<Any>) -> Result<Self, Box<dyn Error>> {
        let (pattern_strs, action_strs, output_strs) = matcher::parse(input)?;

        dbg!(&pattern_strs);
        dbg!(&action_strs);
        dbg!(&output_strs);

        let mut patterns = Vec::new();
        let mut actions = Vec::new();
        let mut outputs: Vec<OutputMapping> = Vec::new();

        let mut relations_in_pattern_strs = Vec::new();
        for pattern_str in pattern_strs.iter() {
            relations_in_pattern_strs.extend(get_relations(pattern_str.clone())?);
        }
        let pattern_strs = relations_in_pattern_strs;

        dbg!(&pattern_strs);

        fn get_capture(captures: &pcre2::bytes::Captures, name: &str) -> Option<String> {
            captures
                .name(name)
                .map(|m| std::str::from_utf8(m.as_bytes()).unwrap().to_string())
        }

        // TODO: allow to alias an edge as well
        let edge_pattern_regex = Regex::new(
            r#"(?x)
               (?:(?P<v1_alias>\w+):)?
               (?P<v1_table>\w+)
               (?P<direction1><-|->)
               \(?(?P<edge>\w+)(?:\s+where\s+(?P<condition>.*)\))?
               (?P<direction2><-|->)
               (?:(?P<v2_alias>\w+):)?
               (?P<v2_table>\w+)"#,
        )?;

        for pattern_str in pattern_strs {
            dbg!(&pattern_str);

            if let Some(captures) = edge_pattern_regex.captures(pattern_str.as_bytes())? {
                dbg!(&captures);

                let v1_alias = get_capture(&captures, "v1_alias");
                let v1_table = get_capture(&captures, "v1_table").unwrap();
                let edge = get_capture(&captures, "edge").unwrap();
                let conditions = get_capture(&captures, "condition");
                let direction = match get_capture(&captures, "direction1").unwrap().as_str() {
                    "->" => Direction::Right,
                    _ => Direction::Left,
                };
                let v2_alias = get_capture(&captures, "v2_alias");
                let v2_table = get_capture(&captures, "v2_table").unwrap();

                patterns.push(Pattern::Edge(EdgePattern {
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
                }));
            }
        }

        // p->acted_and_directed->m
        let action_regex = Regex::new(
            r#"(?x)
               (?P<from_alias>\w+)
               (?P<direction><-|->)
               (?P<edge>[^><]+)
               \k<direction>
               (?P<to_alias>\w+)"#,
        )?;

        for action_str in action_strs {
            if let Some(captures) = action_regex.captures(action_str.as_bytes())? {
                dbg!(&captures);
                actions.push(ActionPattern {
                    from_alias: get_capture(&captures, "from_alias").unwrap(),
                    edge: get_capture(&captures, "edge").unwrap(),
                    direction: Direction::from(get_capture(&captures, "direction").unwrap()),
                    to_alias: get_capture(&captures, "to_alias").unwrap(),
                });
            }
        }

        if output_strs.len() > 1 {
            return Err(Box::new(PatternMatcherError::ParseError(
                "Only one output line is allowed".to_string(),
            )));
        }
        if output_strs.is_empty() {
            //TODO we return all captured aliases in this case
            return Err(Box::new(PatternMatcherError::ParseError(
                "At least one output line is required".to_string(),
            )));
        }

        let output_str = &output_strs[0];
        // m as movieId, m.title as movie, p as personId, p.name as actor
        let output_regex =
            Regex::new(r#"(?P<alias>\w+)(?:\.(?P<field>\w+))?(?:\s+as\s+(?P<rename>\w+))?"#)?;

        for captures in output_regex.captures_iter(output_str.as_bytes()) {
            let captures = captures.unwrap();
            dbg!(&captures);
            let alias = get_capture(&captures, "alias").unwrap();
            let field = get_capture(&captures, "field").unwrap_or_else(|| "id".to_string());
            let rename = get_capture(&captures, "rename").unwrap_or_else(|| field.clone());

            if let Some(output_mapping) = outputs.iter_mut().find(|o| o.alias == alias) {
                output_mapping.fields.push((field, rename));
            } else {
                outputs.push(OutputMapping {
                    alias,
                    fields: vec![(field, rename)],
                });
            }
        }

        Ok(PatternMatcher {
            patterns,
            actions,
            outputs,
            db,
        })
    }

    async fn match_edges(
        &self,
        aliases: HashMap<String, Value>,
        relations: &BTreeMap<RecordId, Vec<RecordId>>,
        update_type: MatchType,
        matched_index: usize,
    ) -> Option<BTreeMap<RecordId, Vec<RecordId>>> {
        let mut patterns: Vec<EdgePattern> = self
            .patterns
            .clone()
            .iter()
            .filter_map(|pattern| match pattern {
                Pattern::Edge(edge_pattern) => Some(edge_pattern.clone()),
            })
            .collect();

        if patterns.is_empty() {
            return None;
        }
        debug!("matched_index: {:?}", matched_index);
        dbg!(&matched_index);
        let mut aliases = aliases.clone();
        let mut relations = relations.clone();
        if relations.len() != 1 {
            panic!("Expected vectors of only one element for the existing aliases");
        }

        let (cmp, timestamp) = match update_type {
            MatchType::PreUpdate(timestamp) => ("<", timestamp),
            MatchType::PostUpdate(timestamp) => ("<=", timestamp),
        };

        let matched_pattern = patterns.swap_remove(matched_index);

        fn extract_existing_filter(conditions: &Option<String>) -> String {
            if let Some(conditions) = conditions {
                format!(" AND {}", conditions)
            } else {
                "".to_string()
            }
        }

        if cmp == "<" {
            let direction = matched_pattern.direction.to_string();
            let query = format!(
                r#"{}{direction}({} where timestamp {cmp} <datetime>$timestamp{}){direction}{} contains {}"#,
                aliases.get(matched_pattern.v1_alias_info.alias.as_ref()?)?,
                matched_pattern.edge,
                extract_existing_filter(&matched_pattern.conditions),
                matched_pattern.v2_table,
                aliases.get(matched_pattern.v2_alias_info.alias.as_ref()?)?,
            );
            dbg!(&query);
            let mut result = self
                .db
                .query(query)
                .bind(("timestamp", timestamp))
                .await
                .ok()?;
            dbg!(&result);
            if !result.take::<Option<bool>>(0).ok()?.unwrap_or(false) {
                return None;
            }
        }

        let mut no_more_work = false;

        // TODO we need to add new relations and take into account that aliases are vectors now, so we'll need to loop over them
        loop {
            if patterns.is_empty() {
                break;
            }
            if no_more_work {
                // last iteration didn't do anything
                return None;
            }
            no_more_work = true;
            // sort patterns based on known aliases. if an alias is known then we would at least have v1 set
            patterns = Self::adjust_pattern_directions(&patterns, &aliases);
            dbg!(&patterns);

            let mut remaining_patterns = Vec::new();
            let mut collected_aliases = HashMap::new();

            let mut grouped_patterns: HashMap<
                (String, Option<String>, String),
                Vec<(EdgePattern, String)>,
            > = HashMap::new();

            for edge_pattern in patterns.iter() {
                let new_pattern = edge_pattern.clone();
                let direction = new_pattern.direction.to_string();

                if edge_pattern.v1_alias_info.in_cache {
                    no_more_work = false;
                    let v1_alias = edge_pattern.v1_alias_info.alias.clone().unwrap();

                    if edge_pattern.v2_alias_info.in_cache {
                        // Not sure when this guy should be triggered
                        // It should happen for the current event but we already took care earlier
                        warn!("we got both v1 and v2 aliases in cache!");
                        let v2_alias = edge_pattern.v2_alias_info.alias.clone().unwrap();
                        let v1 = get_alias_value_from_cache(&aliases, v1_alias.clone());
                        let v2 = get_alias_value_from_cache(&aliases, v2_alias.clone());

                        let query_string = format!(
                            "{}{direction}({} where timestamp {cmp} <datetime>$timestamp{}){direction}{} contains {}",
                            v1,
                            edge_pattern.edge,
                            extract_existing_filter(&edge_pattern.conditions),
                            edge_pattern.v2_table,
                            v2,
                        );
                        let query = self.db.query(query_string).bind(("timestamp", timestamp));

                        if !is_valid(query).await? {
                            dbg!(format!("(v1({v1}), v2({v2})) is not valid"));
                            return None;
                        }
                        no_more_work = false; // not sure we need it here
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
                            .push((new_pattern, direction));
                    }
                } else {
                    remaining_patterns.push(new_pattern);
                    continue;
                }
            }
            patterns = remaining_patterns;
            for (key, group) in grouped_patterns {
                println!("grouped_patterns");
                dbg!(&key);
                let (v1_alias, v2_alias_info, v2_table) = key;
                let v1 = get_alias_value_from_cache(&aliases, v1_alias.clone());

                match v2_alias_info {
                    Some(v2_alias) => {
                        debug!("Collecting values for alias {}", v2_alias);
                        let queries: Vec<String> = group
                            .iter()
                            .map(|(pattern, direction)| {
                                format!(
                                    r#"{v1}{direction}({edge} where timestamp {cmp} <datetime>$timestamp{filters}){direction}{v2_table}"#,
                                    edge = pattern.edge,
                                    filters = extract_existing_filter(&pattern.conditions),
                                )
                            })
                            .collect();

                        dbg!(&queries);

                        let mut result = self
                            .db
                            .query(format!("array::intersect({})", queries.join(",")))
                            .bind(("timestamp", timestamp))
                            .await
                            .ok()?;

                        dbg!(&result);

                        let record_ids: Vec<RecordId> = result.take(0).ok()?;
                        dbg!(&record_ids);
                        if record_ids.is_empty() {
                            dbg!(format!("(v1({v1}), v2({v2_alias})) can't find a match"));
                            return None;
                        }
                        dbg!(&record_ids);
                        dbg!(&relations);
                        // TODO: should we ensure we don't have duplicates ? I don't think so
                        relations
                            .entry(v1.clone().to_string().parse().unwrap())
                            .or_insert_with(Vec::new)
                            .extend(
                                record_ids
                                    .iter()
                                    .map(|v| v.clone().to_string().parse().unwrap()),
                            );
                        dbg!(&relations);

                        let entry = collected_aliases
                            .entry(v2_alias.clone())
                            .or_insert_with(|| Vec::<RecordId>::new());

                        if !entry.is_empty() {
                            println!("entry for {} is not empty", v2_alias);
                            entry.retain(|item| record_ids.contains(item));
                        } else {
                            println!("entry for {} is empty", v2_alias);
                            entry.extend(record_ids)
                        }
                    }
                    None => {
                        debug!("Ensuring query return something");
                        for (pattern, direction) in group {
                            let query_string = format!(
                                "{}{direction}({} where timestamp {cmp} <datetime>$timestamp){direction}{} != []",
                                v1, pattern.edge, v2_table,
                            );
                            let query = self.db.query(query_string).bind(("timestamp", timestamp));

                            if !is_valid(query).await? {
                                dbg!(format!("(v1{v1}, None) is not valid"));
                                return None;
                            }
                        }
                    }
                }
            }
            aliases.extend(
                collected_aliases
                    .into_iter()
                    .map(|(k, v)| (k, Value::Multiple(v))),
            );
            dbg!(&aliases);
        }
        return Some(relations);
    }

    pub async fn match_event(&self, event: &Event) -> Option<Vec<HashMap<RecordId, RecordId>>> {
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
        let mut aliases: HashMap<String, Value> = HashMap::new();
        let matched_index =
            get_matched_pattern_index_and_store_aliases(&event, &self.patterns, &mut aliases)
                .expect("we should have a match");

        let Event::Edge {
            timestamp,
            r#in,
            out,
            ..
        } = event;

        let mut initial_relations = BTreeMap::new();
        let source: RecordId = r#in.clone().to_string().parse().unwrap();
        initial_relations.insert(
            source.clone(),
            vec![out.clone().to_string().parse().unwrap()],
        );
        let pre_update_matches = self
            .match_edges(
                aliases.clone(),
                &initial_relations,
                MatchType::PreUpdate(timestamp.clone()),
                matched_index,
            )
            .await;
        let post_update_matches = self
            .match_edges(
                aliases.clone(),
                &initial_relations,
                MatchType::PostUpdate(timestamp.clone()),
                matched_index,
            )
            .await;

        if pre_update_matches.is_none() {
            if let Some(post_update_matches) = post_update_matches {
                return Some(calculate_full_paths(&post_update_matches, &source));
            }
        }

        if post_update_matches.is_none() {
            return None;
        }

        // Step 4: Compare the results to find new matches
        let new_matches =
            find_new_elements(&pre_update_matches.unwrap(), &post_update_matches.unwrap());
        return Some(calculate_full_paths(&new_matches, &source));
    }

    pub fn adjust_pattern_directions(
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
                let potential_alias = &edge_pattern.v1_table;
                if aliases.contains_key(potential_alias) {
                    new_pattern.v1_alias_info.alias = Some(potential_alias.clone());
                    new_pattern.v1_alias_info.in_cache = true;
                } else {
                    v1_alias_is_none = true;
                }
            }

            if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
                if aliases.contains_key(&v2_alias.clone()) {
                    new_pattern.v2_alias_info.in_cache = true;
                }
            } else {
                // Added block to check if the table name is not an alias and set the alias to the table name
                let potential_alias = &edge_pattern.v2_table;
                if aliases.contains_key(potential_alias) {
                    new_pattern.v2_alias_info.alias = Some(potential_alias.clone());
                    new_pattern.v2_alias_info.in_cache = true;
                }
            }

            if (v1_alias_is_none || !new_pattern.v1_alias_info.in_cache)
                && new_pattern.v2_alias_info.in_cache
            {
                new_pattern = new_pattern.with_reversed_direction();
            }

            ordered_patterns.push(new_pattern);
        }

        ordered_patterns
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use surrealdb::Surreal;
    use surrealdb::engine::any::connect;

    async fn get_db() -> surrealdb::Result<Surreal<Any>> {
        let db = connect("mem://").await?;
        db.use_ns("test").use_db("test").await?;
        Ok(db)
    }

    #[tokio::test]
    async fn test_with_reversed_direction() {
        let mut edge_pattern = EdgePattern::new(
            Some("a".to_string()),
            "table1".to_string(),
            "edge1".to_string(),
            None,
            Direction::Left,
            Some("b".to_string()),
            "table2".to_string(),
        )
        .unwrap();
        edge_pattern.v2_alias_info.in_cache = true;
        let reversed_edge_pattern = edge_pattern.with_reversed_direction();
        assert!(reversed_edge_pattern.v1_alias_info.in_cache);
        assert_eq!(
            reversed_edge_pattern.v1_alias_info.alias,
            Some("b".to_string())
        );
        assert_eq!(reversed_edge_pattern.v1_table, "table2".to_string());
        assert!(matches!(reversed_edge_pattern.direction, Direction::Right));
        assert_eq!(
            reversed_edge_pattern.v2_alias_info.alias,
            Some("a".to_string())
        );
        assert_eq!(reversed_edge_pattern.v2_table, "table1".to_string());
        assert!(!reversed_edge_pattern.v2_alias_info.in_cache);
    }

    #[tokio::test]
    async fn test_adjust_pattern_directions() {
        let patterns = vec![
            EdgePattern::new(
                Some("a".to_string()),
                "table1".to_string(),
                "edge1".to_string(),
                None,
                Direction::Left,
                Some("b".to_string()),
                "table2".to_string(),
            )
            .unwrap(),
            EdgePattern::new(
                Some("c".to_string()),
                "table3".to_string(),
                "edge2".to_string(),
                None,
                Direction::Right,
                Some("d".to_string()),
                "table4".to_string(),
            )
            .unwrap(),
        ];

        let mut aliases = HashMap::<String, Value>::new();
        aliases.insert("b".to_string(), Value::from(RecordId::from(("b", 10))));
        aliases.insert("d".to_string(), Value::from(RecordId::from(("d", 21))));

        let ordered_patterns = PatternMatcher::adjust_pattern_directions(&patterns, &aliases);

        let [edge_pattern_ab, edge_pattern_cd] = &ordered_patterns[..] else {
            panic!("Expected exactly two patterns");
        };

        assert_eq!(edge_pattern_ab.v1_alias_info.alias, Some("b".to_string()));
        assert!(edge_pattern_ab.v1_alias_info.in_cache);
        assert!(matches!(edge_pattern_ab.direction, Direction::Right));
        assert_eq!(edge_pattern_ab.v2_alias_info.alias, Some("a".to_string()));
        assert!(!edge_pattern_ab.v2_alias_info.in_cache);

        assert_eq!(edge_pattern_cd.v1_alias_info.alias, Some("d".to_string()));
        assert!(edge_pattern_cd.v1_alias_info.in_cache);
        assert!(matches!(edge_pattern_cd.direction, Direction::Left));
        assert_eq!(edge_pattern_cd.v2_alias_info.alias, Some("c".to_string()));
        assert!(!edge_pattern_cd.v2_alias_info.in_cache);
    }

    impl PatternMatcher {
        pub fn get_fields(&self) -> (&Vec<Pattern>, &Vec<ActionPattern>, &Vec<OutputMapping>) {
            (&self.patterns, &self.actions, &self.outputs)
        }
    }

    #[tokio::test]
    async fn test_new_pattern_matcher() {
        let db = get_db().await.unwrap();
        let pattern_matcher = PatternMatcher::new(
            r#"
                /
                    u:user->has_rated->m:movie<-was_awarded<-award
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
            db,
        )
        .expect("Pattern matcher should be created");
        let (patterns, actions, outputs) = pattern_matcher.get_fields();
        assert_eq!(
            patterns,
            &vec![
                Pattern::Edge(
                    EdgePattern::new(
                        Some("u".to_string()),
                        "user".to_string(),
                        "has_rated".to_string(),
                        None,
                        Direction::Right,
                        Some("m".to_string()),
                        "movie".to_string(),
                    )
                    .expect("Failed to create EdgePattern")
                ),
                Pattern::Edge(
                    EdgePattern::new(
                        Some("m".to_string()),
                        "movie".to_string(),
                        "was_awarded".to_string(),
                        None,
                        Direction::Left,
                        None,
                        "award".to_string(),
                    )
                    .expect("Failed to create EdgePattern")
                )
            ]
        );
        assert_eq!(
            actions,
            &vec![ActionPattern {
                from_alias: "p".to_string(),
                edge: "acted_and_directed".to_string(),
                direction: Direction::Right,
                to_alias: "m".to_string(),
            }]
        );
        assert_eq!(
            outputs,
            &vec![
                OutputMapping {
                    alias: "m".to_string(),
                    fields: vec![
                        ("id".to_string(), "movieId".to_string()),
                        ("title".to_string(), "movie".to_string())
                    ],
                },
                OutputMapping {
                    alias: "p".to_string(),
                    fields: vec![
                        ("id".to_string(), "personId".to_string()),
                        ("name".to_string(), "actor".to_string())
                    ],
                }
            ]
        );
    }

    #[tokio::test]
    async fn test_match_edges_returns_none() {
        let db = get_db().await.unwrap();
        let pattern_matcher = PatternMatcher::new(
            r#"
                /
                    u:user->has_rated->m:movie
                / -> m as movieId
            "#,
            db,
        );

        let aliases: HashMap<String, Value> = HashMap::new();
        let mut initial_relations: BTreeMap<RecordId, Vec<RecordId>> = BTreeMap::new();
        initial_relations.insert(
            "user:1".to_string().parse().unwrap(),
            vec!["movie:1".to_string().parse().unwrap()],
        );

        let timestamp: chrono::DateTime<chrono::Utc> = "2025-01-20T01:12:50.665Z"
            .parse()
            .expect("Invalid datetime format");
        let matched_index = 0;

        let empty_matches = pattern_matcher
            .expect("Pattern matcher should be created")
            .match_edges(
                aliases,
                &initial_relations,
                MatchType::PreUpdate(timestamp.clone()),
                matched_index,
            )
            .await;

        assert!(empty_matches.is_none());
    }

    #[tokio::test]
    async fn test_match_edges_pre_update() {
        let db = get_db().await.unwrap();
        let timestamp: chrono::DateTime<chrono::Utc> = "2025-01-20T01:12:50.000Z".parse().unwrap();
        db.query("CREATE user:1, movie:1, person:10")
            .query(
                r#"RELATE user:1->has_rated->movie:1 CONTENT {rating: 5, timestamp: $timestamp}"#,
            )
            .query(r#"RELATE person:10->acted_in->movie:1 CONTENT {timestamp: $timestamp}"#)
            .query(r#"RELATE movie:1<-directed<-person:10 CONTENT {timestamp: $timestamp}"#)
            .bind(("timestamp", timestamp))
            .await
            .unwrap();
        let pattern_matcher = PatternMatcher::new(
            r#"
                /
                    u:user->(has_rated where rating >= 4)->m:movie
                    m:movie<-acted_in<-p:person
                    p:person->directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
            db,
        )
        .expect("Pattern matcher should be created");

        let mut aliases = HashMap::new();
        aliases.insert("u".to_string(), Value::Single(RecordId::from(("user", 1))));
        aliases.insert("m".to_string(), Value::Single(RecordId::from(("movie", 1))));

        let mut initial_relations = BTreeMap::new();
        initial_relations.insert(
            "user:1".to_string().parse().unwrap(),
            vec!["movie:1".to_string().parse().unwrap()],
        );

        let timestamp: chrono::DateTime<chrono::Utc> = "2025-01-20T01:12:50.665Z"
            .parse()
            .expect("Invalid datetime format");
        let matched_index = 0;
        let pre_update_matches = pattern_matcher
            .expect("Pattern matcher should be created")
            .match_edges(
                aliases.clone(),
                &initial_relations,
                MatchType::PreUpdate(timestamp.clone()),
                matched_index,
            )
            .await;
        assert_eq!(
            pre_update_matches,
            Some(
                [
                    (
                        RecordId::from(("movie", 1)),
                        vec![RecordId::from(("person", 10))]
                    ),
                    (
                        RecordId::from(("user", 1)),
                        vec![RecordId::from(("movie", 1))]
                    )
                ]
                .iter()
                .cloned()
                .collect()
            )
        );
    }

    #[tokio::test]
    async fn test_match_edges_post_update() {
        println!("HERE ");
        let db = get_db().await.unwrap();
        db.query("CREATE user:1, movie:1, person:10")
            .query(r#"RELATE user:1->has_rated->movie:1 CONTENT {rating: 5, timestamp: d"2025-01-20T01:12:50.000Z"}"#)
            .query("RELATE person:10->acted_in->movie:1")
            .query("RELATE movie:1<-directed<-person:10")
            .await
            .unwrap();
        let pattern_matcher = PatternMatcher::new("", db);

        let mut aliases = HashMap::new();
        aliases.insert("u".to_string(), Value::Single(RecordId::from(("user", 1))));
        aliases.insert("m".to_string(), Value::Single(RecordId::from(("movie", 1))));

        let mut initial_relations = BTreeMap::new();
        initial_relations.insert(
            "user:1".to_string().parse().unwrap(),
            vec!["movie:1".to_string().parse().unwrap()],
        );

        let timestamp: chrono::DateTime<chrono::Utc> = "2025-01-20T01:12:50.000Z"
            .parse()
            .expect("Invalid datetime format");
        let matched_index = 0;
        let post_update_matches = pattern_matcher
            .expect("Pattern matcher should be created")
            .match_edges(
                aliases.clone(),
                &initial_relations,
                MatchType::PostUpdate(timestamp.clone()),
                matched_index,
            )
            .await;
        assert_eq!(
            post_update_matches,
            Some(
                [
                    (
                        RecordId::from(("movie", 1)),
                        vec![RecordId::from(("person", 10))]
                    ),
                    (
                        RecordId::from(("user", 1)),
                        vec![RecordId::from(("movie", 1))]
                    )
                ]
                .iter()
                .cloned()
                .collect()
            )
        );
    }
}
