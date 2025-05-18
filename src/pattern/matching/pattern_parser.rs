use super::types::{AliasInfo, Direction, EdgePattern, Pattern};
use crate::pattern::matching::error::PatternMatcherError;
use crate::pattern::matching::pattern_matcher::PatternMatcher;
use crate::pattern::{action::ActionPattern, output::OutputMapping};
use pcre2::bytes::Regex;
use std::error::Error;

impl PatternMatcher {
    fn get_capture(captures: &pcre2::bytes::Captures, name: &str) -> Option<String> {
        captures
            .name(name)
            .map(|m| std::str::from_utf8(m.as_bytes()).unwrap().to_string())
    }

    pub(crate) fn parse_patterns(pattern_strs: &[String]) -> Result<Vec<Pattern>, Box<dyn Error>> {
        let mut patterns = Vec::new();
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
            if let Some(captures) = edge_pattern_regex.captures(pattern_str.as_bytes())? {
                let v1_alias = Self::get_capture(&captures, "v1_alias");
                let v1_table = Self::get_capture(&captures, "v1_table").unwrap();

                let edge = Self::get_capture(&captures, "edge").unwrap();
                let conditions = Self::get_capture(&captures, "condition");
                let direction = match Self::get_capture(&captures, "direction1").unwrap().as_str() {
                    "->" => Direction::Right,
                    _ => Direction::Left,
                };
                let v2_alias = Self::get_capture(&captures, "v2_alias");
                let v2_table = Self::get_capture(&captures, "v2_table").unwrap();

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
        Ok(patterns)
    }

    pub(crate) fn parse_actions(
        action_strs: &[String],
    ) -> Result<Vec<ActionPattern>, Box<dyn Error>> {
        // p->acted_and_directed->m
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
                dbg!(&captures);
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
    ) -> Result<Vec<OutputMapping>, Box<dyn Error>> {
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
