use crate::graph::utils::filter_out_sub_objects;
use lazy_static::lazy_static;
use log::debug;
use regex::Regex;
use std::collections::HashMap;
use vrl::{
    path::{OwnedTargetPath, OwnedValuePath},
    prelude::*,
};

lazy_static! {
    static ref RE_EDGE: Regex = Regex::new(r"((?:@\w+|@|\w+)|(?:->|<-))").unwrap();
    static ref RE_PARTS_REGEX: Regex = Regex::new(r"(@\w+|@|\w+)").unwrap();
}

#[derive(Debug)]
struct RelateEdge {
    left: String,
    action: String,
    right: String,
}

impl RelateEdge {
    fn parse(edge: &str) -> Result<Self, String> {
        let parts: Vec<&str> = RE_PARTS_REGEX.find_iter(edge).map(|m| m.as_str()).collect();
        if parts.len() != 3 {
            return Err(format!("Invalid edge format: {edge}"));
        }

        Ok(RelateEdge {
            left: parts[0].to_string(),
            action: parts[1].to_string(),
            right: parts[2].to_string(),
        })
    }
}

struct EdgeProcessor;

impl EdgeProcessor {
    fn get_edges(input: String) -> Result<Vec<String>, String> {
        let parts: Vec<String> = RE_EDGE
            .captures_iter(&input)
            .map(|c| c.get(0).unwrap().as_str().to_string())
            .collect();

        if parts.len() % 4 != 1 {
            return Err(format!(
                "Invalid number of elements in the input string {input}"
            ));
        }
        for i in (1..parts.len()).step_by(4) {
            if parts[i] != parts[i + 2] {
                return Err(format!(
                    "Mixed direction of edges in the input string {input}"
                ));
            }
        }
        let mut edges = Vec::new();
        let mut i = 0;

        while i + 4 < parts.len() {
            edges.push(format!(
                "{}{}{}{}{}",
                parts[i],
                parts[i + 1],
                parts[i + 2],
                parts[i + 3],
                parts[i + 4]
            ));
            i += 4;
        }

        Ok(edges)
    }

    fn extract_id(root: &Value, path: &OwnedValuePath) -> Resolved {
        let value = root.get(path).ok_or(ValueError::Expected {
            got: Kind::null(),
            expected: Kind::bytes(),
        })?;

        Ok(value.to_owned())
    }

    fn get_vertex_id(root: &Value, vertex: &str) -> Result<Value, String> {
        Self::extract_id(
            root,
            &format!("{}.id", &vertex[1..]) // remove the leading @
                .parse::<OwnedValuePath>()
                .unwrap(),
        )
        .map_err(|_| format!("vertex {vertex} can't be found"))
    }

    fn get_action_content(
        root: &Value,
        action: &str,
        left_id: &Value,
        right_id: &Value,
    ) -> Result<(std::collections::HashMap<String, Value>, String), String> {
        let mut action_content: HashMap<String, Value> = HashMap::new();
        let mut action_name = action.to_string();

        if action_name.starts_with('@') {
            action_name = action[1..].to_string();
            let action_value = if action_name.is_empty() {
                root.clone()
            } else {
                Self::extract_id(root, &action_name.parse::<OwnedValuePath>().unwrap())
                    .unwrap_or(Value::Null)
            };

            if let Value::Object(content) = action_value {
                if let Some(id_value) = content.get("id") {
                    if action_name.is_empty() {
                        if let Some(id_str) = id_value.as_str() {
                            action_name = id_str.split(':').next().unwrap_or("").to_string();
                        }
                    }
                    action_content = filter_out_sub_objects(content);
                } else {
                    return Err(format!("edge @{action_name} does not have an id"));
                }
            } else {
                return Err(format!("edge @{action_name} can't be found"));
            }
        } else {
            action_content.insert("id".to_string(), format!("[{left_id}, {right_id}]").into());
        }
        action_content.remove("_meerkat_");
        Ok((action_content, action_name))
    }

    fn format_relate(
        edge: &str,
        left_id: &Value,
        right_id: &Value,
        action_content: &std::collections::HashMap<String, Value>,
        action_name: &str,
    ) -> String {
        if edge.contains("<-") {
            format!(
                "RELATE {left_id}<-{action_name}<-{right_id} CONTENT {}",
                serde_json::to_value(action_content).unwrap()
            )
        } else {
            format!(
                "RELATE {left_id}->{action_name}->{right_id} CONTENT {}",
                serde_json::to_value(action_content).unwrap()
            )
        }
    }

    fn create_edges(value: Value, ctx: &mut Context) -> Resolved {
        let edges = Self::get_edges(value.to_string())?;

        let root = ctx
            .target()
            .target_get(&OwnedTargetPath::event_root())
            .expect("must never fail")
            .expect("always a value");

        let mut results = Vec::new();

        debug!("[VRL] create_edges sql_queries:");
        for edge in edges {
            let relate_edge = RelateEdge::parse(&edge)?;
            let left_id = Self::get_vertex_id(&root, &relate_edge.left)?;
            let right_id = Self::get_vertex_id(&root, &relate_edge.right)?;
            let (action_content, action_name) =
                Self::get_action_content(&root, &relate_edge.action, &left_id, &right_id)?;

            let sql =
                Self::format_relate(&edge, &left_id, &right_id, &action_content, &action_name);
            debug!("[VRL] {}", sql);
            results.push(sql);
        }

        let target = ctx.target_mut();
        let meerkat_path = OwnedTargetPath::event("._meerkat_".parse::<OwnedValuePath>().unwrap());
        if let Some(Value::Array(ref mut arr)) = target.target_get_mut(&meerkat_path)? {
            arr.extend(results.into_iter().map(Value::from));
            debug!("[VRL] data in arr: {:?}", arr);
            return Ok(Value::Array(arr.clone()));
        }
        target.target_insert(
            &meerkat_path,
            Value::Array(results.into_iter().map(Value::from).collect()),
        )?;

        Ok(Value::Null)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CreateEdges;

impl Function for CreateEdges {
    fn identifier(&self) -> &'static str {
        "create_edges"
    }

    fn parameters(&self) -> &'static [Parameter] {
        &[Parameter {
            keyword: "value",
            kind: kind::BYTES,
            required: true,
        }]
    }

    fn examples(&self) -> &'static [Example] {
        &[
            Example {
                title: "Missing left vertex",
                source: indoc! {r#"
                    . = {"person": {"id": "2"}, "acted_in": {"id": "3"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Err("vertex @movie can't be found"),
            },
            Example {
                title: "Missing right vertex",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Err("vertex @person can't be found"),
            },
            Example {
                title: "@movie<-acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Ok(r#"{"movie": {"id": "1"}, "person": {"id": "2"}, "_sql": [
                    "RELATE movie:1<-acted_in<-person:2 CONTENT {"id": ["1", "2"]}"
                ]}"#),
            },
            Example {
                title: "failing @movie<-@acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}}
                    create_edges("@movie<-@acted_in<-@person")
                "#},
                result: Err("vertex @acted_in can't be found"),
            },
            Example {
                title: "@movie<-@acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}, "acted_in": {}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Err("vertex @acted_in does not have an id"),
            },
            Example {
                title: "@movie<-@acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}, "acted_in": {"id": "3"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Ok(r#"{"movie": {"id": "1"}, "person": {"id": "2"}, "_sql": [
                    "RELATE movie:1<-acted_in<-person:2 CONTENT {"id": "3"}"
                ]}"#),
            },
        ]
    }

    fn compile(
        &self,
        _state: &state::TypeState,
        _: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
        let value = arguments.required("value");

        Ok(CreateEdgesFn { value }.as_expr())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CreateEdgesFn {
    value: Box<dyn Expression>,
}

impl FunctionExpression for CreateEdgesFn {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        let value = self.value.resolve(ctx)?;

        EdgeProcessor::create_edges(value, ctx)
    }

    fn type_def(&self, _: &state::TypeState) -> TypeDef {
        TypeDef::bytes().fallible()
    }
}

impl fmt::Display for CreateEdgesFn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_edges() {
        assert_eq!(
            EdgeProcessor::get_edges(
                "@movie<-@acted_in<-@person->played->@<-has_role<-@movie".to_string()
            ),
            Ok(vec![
                "@movie<-@acted_in<-@person".to_string(),
                "@person->played->@".to_string(),
                "@<-has_role<-@movie".to_string(),
            ])
        );

        assert_eq!(
            EdgeProcessor::get_edges("@a<-@b<-@c<-@d<-@e".to_string()),
            Ok(vec!["@a<-@b<-@c".to_string(), "@c<-@d<-@e".to_string()])
        );

        for input in vec!["@a->@b", "@a->@b->@c<-@d"] {
            assert_eq!(
                EdgeProcessor::get_edges(input.to_string()),
                Err(format!(
                    "Invalid number of elements in the input string {input}"
                ))
            );
        }

        assert_eq!(
            EdgeProcessor::get_edges("@a->@b<-@c<-@d->@e".to_string()),
            Err("Mixed direction of edges in the input string @a->@b<-@c<-@d->@e".to_string())
        );
    }
}
