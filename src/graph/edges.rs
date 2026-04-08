use crate::graph::utils::remove_sub_objects;
use crate::utils::get_relations;
use regex::Regex;
use std::collections::HashMap;
use std::sync::LazyLock;
use tracing::debug;
use vrl::{
    path::{OwnedTargetPath, OwnedValuePath},
    prelude::*,
};

static RE_PARTS_REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(@\w+|@|\w+)").unwrap());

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
        get_relations(input)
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
    ) -> Result<std::collections::HashMap<String, Value>, String> {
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
                match content.get("id") {
                    Some(id @ (Value::Bytes(_) | Value::Object(_))) => {
                        let id = id.clone();
                        action_content = remove_sub_objects(content);
                        action_content.insert("id".to_string(), id);
                    }
                    _ => return Err(format!("edge @{action_name} does not have an id")),
                }
            } else {
                return Err(format!("edge @{action_name} can't be found"));
            }
        } else {
            action_content.insert(
                "id".to_string(),
                Value::Object(
                    [(
                        KeyString::from(action_name.clone()),
                        Value::Array(vec![left_id.clone(), right_id.clone()]),
                    )]
                    .into_iter()
                    .collect(),
                ),
            );
        }
        action_content.remove("_meerkat_");
        Ok(action_content)
    }

    fn create_edges(value: Value, ctx: &mut Context) -> Resolved {
        let edges = Self::get_edges(value.to_string())?;

        let root = ctx
            .target()
            .target_get(&OwnedTargetPath::event_root())
            .expect("must never fail")
            .expect("always a value");

        let mut results = Vec::new();

        debug!("[VRL] create_edges:");
        for edge in edges {
            let relate_edge = RelateEdge::parse(&edge)?;
            let left_id = Self::get_vertex_id(&root, &relate_edge.left)?;
            let right_id = Self::get_vertex_id(&root, &relate_edge.right)?;
            let action_content =
                Self::get_action_content(&root, &relate_edge.action, &left_id, &right_id)?;
            let e = serde_json::json!({
                "from": left_id,
                "to": right_id,
                "direction": if edge.contains("<-") { "<-" } else { "->" },
                "content": action_content,
            });
            results.push(e);
        }

        let target = ctx.target_mut();
        let meerkat_path =
            OwnedTargetPath::event("._meerkat_.edges".parse::<OwnedValuePath>().unwrap());
        if let Some(Value::Array(arr)) = target.target_get_mut(&meerkat_path)? {
            arr.extend(results.into_iter().map(Value::from));
            return Ok(Value::Null);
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

    fn usage(&self) -> &'static str {
        "Creates graph edges between vertices in the meerkat graph."
    }

    fn category(&self) -> &'static str {
        Category::Object.as_ref()
    }

    fn return_kind(&self) -> u16 {
        kind::NULL
    }

    fn parameters(&self) -> &'static [Parameter] {
        const PARAMETERS: &[Parameter] = &[Parameter::required(
            "value",
            kind::BYTES,
            "The edge specification string (e.g. '@from->edge->@to').",
        )];
        PARAMETERS
    }

    fn examples(&self) -> &'static [Example] {
        &[
            example! {
                title: "Missing left vertex",
                source: indoc! {r#"
                    . = {"person": {"id": "2"}, "acted_in": {"id": "3"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Err("vertex @movie can't be found"),
            },
            example! {
                title: "Missing right vertex",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Err("vertex @person can't be found"),
            },
            example! {
                title: "@movie<-acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Ok(r#"{"movie": {"id": "1"}, "person": {"id": "2"}, "_sql": [
                    "RELATE movie:1<-acted_in<-person:2 CONTENT {"id": ["1", "2"]}"
                ]}"#),
            },
            example! {
                title: "failing @movie<-@acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}}
                    create_edges("@movie<-@acted_in<-@person")
                "#},
                result: Err("vertex @acted_in can't be found"),
            },
            example! {
                title: "@movie<-@acted_in<-@person",
                source: indoc! {r#"
                    . = {"movie": {"id": "1"}, "person": {"id": "2"}, "acted_in": {}}
                    create_edges("@movie<-acted_in<-@person")
                "#},
                result: Err("vertex @acted_in does not have an id"),
            },
            example! {
                title: "@movie<-@acted_in<-@person with id",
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

    #[test]
    fn test_get_action_content_root_with_object_id() {
        // Simulate @person->@->@movie where @ is the root with an Object id
        // (as produced by record_id!)
        let root = Value::Object(
            [
                (
                    KeyString::from("id"),
                    Value::Object(
                        [(
                            KeyString::from("acted_in"),
                            Value::Array(vec![
                                Value::Integer(11181),
                                Value::Integer(1411),
                            ]),
                        )]
                        .into_iter()
                        .collect(),
                    ),
                ),
                (KeyString::from("role"), Value::from("Prince Hamlet")),
                (KeyString::from("tmdbId"), Value::Integer(11181)),
            ]
            .into_iter()
            .collect(),
        );

        let left_id = Value::from("person:11181");
        let right_id = Value::from("movie:1411");

        let result =
            EdgeProcessor::get_action_content(&root, "@", &left_id, &right_id).unwrap();
        assert!(
            result.contains_key("id"),
            "content must preserve the id field"
        );
        assert!(
            result.contains_key("role"),
            "content must preserve non-sub-object fields"
        );
    }

    #[test]
    fn test_get_action_content_root_with_bytes_id() {
        // Simulate @ with a Bytes id (string id)
        let root = Value::Object(
            [
                (KeyString::from("id"), Value::from("edge:123")),
                (KeyString::from("weight"), Value::Integer(5)),
            ]
            .into_iter()
            .collect(),
        );

        let left_id = Value::from("a:1");
        let right_id = Value::from("b:2");

        let result =
            EdgeProcessor::get_action_content(&root, "@", &left_id, &right_id).unwrap();
        assert!(
            result.contains_key("id"),
            "content must preserve the id field"
        );
        assert_eq!(result["id"], Value::from("edge:123"));
    }

    #[test]
    fn test_get_action_content_root_without_id() {
        let root = Value::Object(
            [(KeyString::from("name"), Value::from("no id here"))]
                .into_iter()
                .collect(),
        );

        let result = EdgeProcessor::get_action_content(
            &root,
            "@",
            &Value::from("a:1"),
            &Value::from("b:2"),
        );
        assert!(result.is_err());
    }
}
