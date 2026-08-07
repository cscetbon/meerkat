use crate::graph::utils::append_to_array;
use crate::utils::get_relations;
use regex::Regex;
use std::collections::BTreeMap;
use std::sync::LazyLock;
use tracing::debug;
use vrl::{
    path::{OwnedTargetPath, OwnedValuePath},
    prelude::*,
};

static RE_PARTS_REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(@\w+|@|\w+)").unwrap());

static EDGES_PATH: LazyLock<OwnedTargetPath> = LazyLock::new(|| {
    OwnedTargetPath::event("._meerkat_.edges".parse::<OwnedValuePath>().unwrap())
});

#[derive(Debug, Clone)]
struct RelateEdge {
    left: String,
    action: String,
    right: String,
    direction: &'static str,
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
            direction: if edge.contains("<-") { "<-" } else { "->" },
        })
    }
}

/// Parses an edge specification (e.g. `"@from->edge->@to"`, possibly a chain) into its
/// component `RelateEdge`s once. Used at compile time when the spec is a literal, so the
/// regex-based split/parse doesn't re-run for every ingested row.
fn parse_edge_spec(spec: &str) -> Result<Vec<RelateEdge>, String> {
    get_relations(spec.to_string())?
        .iter()
        .map(|edge| RelateEdge::parse(edge))
        .collect()
}

fn get_vertex_id(root: &Value, vertex: &str) -> Result<Value, String> {
    let path = format!("{}.id", &vertex[1..]).parse::<OwnedValuePath>().unwrap();
    root.get(&path).cloned().ok_or_else(|| format!("vertex {vertex} can't be found"))
}

fn get_action_content(
    root: &Value,
    action: &str,
    left_id: &Value,
    right_id: &Value,
) -> Result<BTreeMap<KeyString, Value>, String> {
    if !action.starts_with('@') {
        return Ok(BTreeMap::from([(
            KeyString::from("id"),
            Value::Object(BTreeMap::from([(
                KeyString::from(action.to_string()),
                Value::Array(vec![left_id.clone(), right_id.clone()]),
            )])),
        )]));
    }

    let name = &action[1..]; // strip leading @
    let action_value: &Value = if name.is_empty() {
        root
    } else {
        let path = name
            .parse::<OwnedValuePath>()
            .map_err(|_| format!("edge @{name} can't be found"))?;
        root.get(&path).ok_or_else(|| format!("edge @{name} can't be found"))?
    };

    let Value::Object(content) = action_value else {
        return Err(format!("edge @{name} can't be found"));
    };

    let Some(id @ (Value::Bytes(_) | Value::Object(_))) = content.get("id").cloned() else {
        return Err(format!("edge @{name} does not have an id"));
    };

    // Clone only the fields kept: nested vertex refs (their own object has an
    // "id") and "id" itself are filtered here by reference, instead of
    // cloning the whole record up front and discarding most of it right after.
    let mut result: BTreeMap<KeyString, Value> = content
        .iter()
        .filter(|(k, v)| {
            k.as_str() != "id" && !matches!(v, Value::Object(inner) if inner.contains_key("id"))
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    result.insert(KeyString::from("id"), id);
    result.remove("_meerkat_");
    Ok(result)
}

/// Runtime fallback for a non-literal edge specification: parses `value` into `RelateEdge`s on
/// every call (can't be precomputed since the spec itself isn't known until resolve time).
fn create_edges_impl(value: Value, ctx: &mut Context) -> Resolved {
    let edges = parse_edge_spec(&value.to_string())?;
    create_edges_with(&edges, ctx)
}

/// Shared implementation: resolves each already-parsed `RelateEdge` against the current row and
/// appends the resulting edge records to `_meerkat_.edges`.
fn create_edges_with(edges: &[RelateEdge], ctx: &mut Context) -> Resolved {
    let root = ctx.target()
        .target_get(&OwnedTargetPath::event_root())
        .expect("must never fail")
        .expect("always a value");

    let mut results = Vec::with_capacity(edges.len());
    debug!("[VRL] create_edges:");
    for relate in edges {
        let left_id = get_vertex_id(root, &relate.left)?;
        let right_id = get_vertex_id(root, &relate.right)?;
        let content = get_action_content(root, &relate.action, &left_id, &right_id)?;
        results.push(Value::Object(BTreeMap::from([
            (KeyString::from("from"), left_id),
            (KeyString::from("to"), right_id),
            (KeyString::from("direction"), Value::from(relate.direction)),
            (KeyString::from("content"), Value::Object(content)),
        ])));
    }

    append_to_array(ctx.target_mut(), &EDGES_PATH, results)?;
    Ok(Value::Null)
}

#[derive(Clone, Copy, Debug)]
pub struct CreateEdges;

impl Function for CreateEdges {
    fn identifier(&self) -> &'static str { "create_edges" }

    fn usage(&self) -> &'static str {
        "Creates graph edges between vertices in the meerkat graph."
    }

    fn category(&self) -> &'static str { Category::Object.as_ref() }

    fn return_kind(&self) -> u16 { kind::NULL }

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
        state: &state::TypeState,
        _: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
        let value = arguments.required("value");

        // If the edge spec is a compile-time literal (the common case: a hard-coded string in
        // the VRL program), parse it once here instead of on every resolved row.
        let parsed = value
            .resolve_constant(state)
            .and_then(|constant| constant.try_bytes_utf8_lossy().ok().map(|s| s.to_string()))
            .and_then(|spec| parse_edge_spec(&spec).ok());

        Ok(CreateEdgesFn { value, parsed }.as_expr())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CreateEdgesFn {
    value: Box<dyn Expression>,
    parsed: Option<Vec<RelateEdge>>,
}

impl FunctionExpression for CreateEdgesFn {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        match &self.parsed {
            Some(edges) => create_edges_with(edges, ctx),
            None => create_edges_impl(self.value.resolve(ctx)?, ctx),
        }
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
    use crate::utils::get_relations;

    #[test]
    fn test_get_edges() {
        assert_eq!(
            get_relations("@movie<-@acted_in<-@person->played->@<-has_role<-@movie".to_string()),
            Ok(vec![
                "@movie<-@acted_in<-@person".to_string(),
                "@person->played->@".to_string(),
                "@<-has_role<-@movie".to_string(),
            ])
        );

        assert_eq!(
            get_relations("@a<-@b<-@c<-@d<-@e".to_string()),
            Ok(vec!["@a<-@b<-@c".to_string(), "@c<-@d<-@e".to_string()])
        );

        for input in &["@a->@b", "@a->@b->@c<-@d"] {
            assert_eq!(
                get_relations(input.to_string()),
                Err(format!("Invalid number of elements in the input string {input}"))
            );
        }

        assert_eq!(
            get_relations("@a->@b<-@c<-@d->@e".to_string()),
            Err("Mixed direction of edges in the input string @a->@b<-@c<-@d->@e".to_string())
        );
    }

    #[test]
    fn test_get_action_content_root_with_object_id() {
        let root = Value::Object(
            [
                (
                    KeyString::from("id"),
                    Value::Object(
                        [(
                            KeyString::from("acted_in"),
                            Value::Array(vec![Value::Integer(11181), Value::Integer(1411)]),
                        )].into_iter().collect(),
                    ),
                ),
                (KeyString::from("role"), Value::from("Prince Hamlet")),
                (KeyString::from("tmdbId"), Value::Integer(11181)),
            ].into_iter().collect(),
        );

        let result = get_action_content(&root, "@", &Value::from("person:11181"), &Value::from("movie:1411")).unwrap();
        assert!(result.contains_key("id"), "content must preserve the id field");
        assert!(result.contains_key("role"), "content must preserve non-sub-object fields");
    }

    #[test]
    fn test_get_action_content_root_with_bytes_id() {
        let root = Value::Object(
            [
                (KeyString::from("id"), Value::from("edge:123")),
                (KeyString::from("weight"), Value::Integer(5)),
            ].into_iter().collect(),
        );

        let result = get_action_content(&root, "@", &Value::from("a:1"), &Value::from("b:2")).unwrap();
        assert!(result.contains_key("id"), "content must preserve the id field");
        assert_eq!(result["id"], Value::from("edge:123"));
    }

    #[test]
    fn test_get_action_content_root_without_id() {
        let root = Value::Object(
            [(KeyString::from("name"), Value::from("no id here"))].into_iter().collect(),
        );

        let result = get_action_content(&root, "@", &Value::from("a:1"), &Value::from("b:2"));
        assert!(result.is_err());
    }
}
