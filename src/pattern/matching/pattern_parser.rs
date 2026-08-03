use super::error::PatternMatcherError;
use super::pattern_matcher::PatternMatcher;
use super::types::{AliasInfo, Direction, EdgePattern, Pattern, VertexPattern};
use crate::pattern::{action::ActionPattern, output::OutputMapping};
use pcre2::bytes::Regex;
use std::error::Error;

impl PatternMatcher {
    fn get_capture(captures: &pcre2::bytes::Captures, name: &str) -> Option<String> {
        captures
            .name(name)
            .map(|m| std::str::from_utf8(m.as_bytes()).unwrap().to_string())
    }

    pub(crate) fn parse_patterns(pattern_strs: &[String]) -> Result<Vec<Pattern>, Box<dyn Error + Send + Sync>> {
        let mut patterns = Vec::new();
        let edge_pattern_regex = Regex::new(
            r#"(?x)
               (?:(?P<v1_alias>\w+):)?
               (?P<v1_table>\w+)
               (?:\[WHERE\s+(?P<v1_filter>[^\]]+)\])?
               (?P<direction1><-|->)
               (?:
                   \((?P<edge_multi>[^)]+)\)
                 |
                   (?P<edge_wildcard>\?)
                 |
                   (?P<edge_single>\w+)
               )
               (?:\[WHERE\s+(?P<edge_filter>[^\]]+)\])?
               (?:\(\s*WHERE\s+(?P<condition>[^)]*)\))?
               (?P<direction2><-|->)
               (?:(?P<v2_alias>\w+):)?
               (?P<v2_table>\w+)
               (?:\[WHERE\s+(?P<v2_filter>[^\]]+)\])?"#,
        )?;

        for pattern_str in pattern_strs {
            if let Some(captures) = edge_pattern_regex.captures(pattern_str.as_bytes())? {
                let v1_alias = Self::get_capture(&captures, "v1_alias");
                let v1_table = Self::get_capture(&captures, "v1_table").unwrap();
                let v1_filter = Self::get_capture(&captures, "v1_filter");

                let direction = match Self::get_capture(&captures, "direction1").unwrap().as_str() {
                    "->" => Direction::Right,
                    _ => Direction::Left,
                };

                let (edge, edge_alternatives, is_wildcard) =
                    if let Some(multi) = Self::get_capture(&captures, "edge_multi") {
                        let alts: Vec<String> = multi
                            .split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect();
                        let primary = alts.first().cloned().unwrap_or_default();
                        (primary, alts, false)
                    } else if Self::get_capture(&captures, "edge_wildcard").is_some() {
                        ("?".to_string(), vec![], true)
                    } else {
                        let single = Self::get_capture(&captures, "edge_single").unwrap();
                        (single.clone(), vec![single], false)
                    };

                let edge_filter = Self::get_capture(&captures, "edge_filter");
                let conditions = Self::get_capture(&captures, "condition");
                let v2_alias = Self::get_capture(&captures, "v2_alias");
                let v2_table = Self::get_capture(&captures, "v2_table").unwrap();
                let v2_filter = Self::get_capture(&captures, "v2_filter");

                patterns.push(Pattern::Edge(EdgePattern {
                    v1_alias_info: AliasInfo {
                        alias: v1_alias,
                        in_cache: false,
                    },
                    v1_table,
                    v1_filter,
                    edge,
                    edge_alternatives,
                    is_wildcard,
                    edge_filter,
                    conditions,
                    direction,
                    v2_alias_info: AliasInfo {
                        alias: v2_alias,
                        in_cache: false,
                    },
                    v2_table,
                    v2_filter,
                }));
            }
        }
        Ok(patterns)
    }

    pub(crate) fn parse_vertex_patterns(
        pattern_strs: &[String],
    ) -> Result<Vec<VertexPattern>, Box<dyn Error + Send + Sync>> {
        let mut patterns = Vec::new();
        let vertex_pattern_regex =
            Regex::new(r#"(?P<alias>\w+):(?P<table>\w+)(?:\[WHERE\s+(?P<filter>[^\]]+)\])?"#)?;

        for pattern_str in pattern_strs {
            if let Some(captures) = vertex_pattern_regex.captures(pattern_str.as_bytes())? {
                let alias = Self::get_capture(&captures, "alias").unwrap();
                let table = Self::get_capture(&captures, "table").unwrap();
                let filter = Self::get_capture(&captures, "filter");

                patterns.push(VertexPattern {
                    alias,
                    table,
                    filter,
                });
            }
        }
        Ok(patterns)
    }

    pub(crate) fn parse_actions(
        action_strs: &[String],
    ) -> Result<Vec<ActionPattern>, Box<dyn Error + Send + Sync>> {
        let mut actions = Vec::new();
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
                actions.push(ActionPattern {
                    from_alias: Self::get_capture(&captures, "from_alias").unwrap(),
                    edge: Self::get_capture(&captures, "edge").unwrap(),
                    direction: Direction::from(Self::get_capture(&captures, "direction").unwrap()),
                    to_alias: Self::get_capture(&captures, "to_alias").unwrap(),
                });
            }
        }
        Ok(actions)
    }

    pub(crate) fn parse_outputs(
        output_strs: &[String],
    ) -> Result<Vec<OutputMapping>, Box<dyn Error + Send + Sync>> {
        if output_strs.len() > 1 {
            return Err(Box::new(PatternMatcherError::ParseError(
                "Only one output line is allowed".to_string(),
            )));
        }
        if output_strs.is_empty() {
            return Err(Box::new(PatternMatcherError::ParseError(
                "At least one output line is required".to_string(),
            )));
        }

        let output_str = &output_strs[0];
        let output_regex =
            Regex::new(r#"(?P<alias>\w+)(?:\.(?P<field>\w+))?(?:\s+as\s+(?P<rename>\w+))?"#)?;

        let mut outputs: Vec<OutputMapping> = Vec::new();
        for captures in output_regex.captures_iter(output_str.as_bytes()) {
            let captures = captures.unwrap();
            let alias = Self::get_capture(&captures, "alias").unwrap();
            let field = Self::get_capture(&captures, "field").unwrap_or_else(|| "id".to_string());
            let rename = Self::get_capture(&captures, "rename").unwrap_or_else(|| field.clone());

            if let Some(output_mapping) = outputs.iter_mut().find(|o| o.alias == alias) {
                output_mapping.fields.push((field, rename));
            } else {
                outputs.push(OutputMapping {
                    alias,
                    fields: vec![(field, rename)],
                });
            }
        }
        Ok(outputs)
    }
}
