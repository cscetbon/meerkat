use super::error::PatternMatcherError;
use super::types::{AliasInfo, Direction, EdgePattern, VertexPattern};
use crate::pattern::{action::ActionPattern, output::OutputMapping};
use pcre2::bytes::Regex;
use std::error::Error;

fn get_capture(captures: &pcre2::bytes::Captures, name: &str) -> Option<String> {
    captures
        .name(name)
        .map(|m| std::str::from_utf8(m.as_bytes()).unwrap().to_string())
}

pub(crate) fn parse_patterns(
    pattern_strs: &[String],
) -> Result<Vec<EdgePattern>, Box<dyn Error + Send + Sync>> {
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
            let v1_alias = get_capture(&captures, "v1_alias");
            let v1_table = get_capture(&captures, "v1_table").unwrap();
            let v1_filter = get_capture(&captures, "v1_filter");

            let direction = match get_capture(&captures, "direction1").unwrap().as_str() {
                "->" => Direction::Right,
                _ => Direction::Left,
            };

            let (edge, edge_alternatives, is_wildcard) =
                if let Some(multi) = get_capture(&captures, "edge_multi") {
                    let alts: Vec<String> = multi
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    let primary = alts.first().cloned().unwrap_or_default();
                    (primary, alts, false)
                } else if get_capture(&captures, "edge_wildcard").is_some() {
                    ("?".to_string(), vec![], true)
                } else {
                    let single = get_capture(&captures, "edge_single").unwrap();
                    (single.clone(), vec![single], false)
                };

            let edge_filter = get_capture(&captures, "edge_filter");
            // Note: the `condition` capture group is intentionally still matched by the
            // regex (removing it risks destabilizing the surrounding pattern) but its
            // value is no longer stored — nothing read it.
            let v2_alias = get_capture(&captures, "v2_alias");
            let v2_table = get_capture(&captures, "v2_table").unwrap();
            let v2_filter = get_capture(&captures, "v2_filter");

            patterns.push(EdgePattern {
                v1_alias_info: AliasInfo { alias: v1_alias },
                v1_table,
                v1_filter,
                edge,
                edge_alternatives,
                is_wildcard,
                edge_filter,
                direction,
                v2_alias_info: AliasInfo { alias: v2_alias },
                v2_table,
                v2_filter,
            });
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
            let alias = get_capture(&captures, "alias").unwrap();
            let table = get_capture(&captures, "table").unwrap();
            let filter = get_capture(&captures, "filter");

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
                from_alias: get_capture(&captures, "from_alias").unwrap(),
                edge: get_capture(&captures, "edge").unwrap(),
                direction: Direction::from(get_capture(&captures, "direction").unwrap()),
                to_alias: get_capture(&captures, "to_alias").unwrap(),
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
    Ok(outputs)
}
