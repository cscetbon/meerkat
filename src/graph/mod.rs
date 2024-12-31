use lazy_static::lazy_static;
use regex::Regex;
use vrl::{path::{OwnedTargetPath, OwnedValuePath}, prelude::*};

lazy_static! {
    static ref RE_EDGE: Regex = Regex::new(r"((?:@\w+|@|\w+)|(?:->|<-))").unwrap();
    static ref RE_PARTS_REGEX: Regex = Regex::new(r"(@\w+|@|\w+)").unwrap();
}

/*
   If receives @movie<-@acted_in<-@person->played->@<-has_role<-@movie it returns
   vec![
     @movie<-@acted_in<-@person,
     @person->played->@,
     @<-has_role<-@movie,
   ]
*/
fn get_edges(something: String) -> Vec<String> {
    let parts: Vec<String> = RE_EDGE.captures_iter(&something)
        .map(|c| c.extract())
        .map(|(_, [entity])| entity.to_string())
        .collect();
    let mut edges = Vec::new();
    let mut i = 0;

    while i + 4 < parts.len() {
        edges.push(
            format!("{}{}{}{}{}", parts[i], parts[i + 1], parts[i + 2], parts[i + 3], parts[i + 4])
        );
        i += 4;
    }

    edges
}

fn extract_id(root: &Value, path: &OwnedValuePath) -> Resolved {
    let mut trimmed = root.clone();
    let values = trimmed
        .remove(path, true)
        .ok_or(ValueError::Expected {
            got: Kind::null(),
            expected: Kind::array(Collection::any()),
        })?
        .try_array()?;

    let events = values
        .into_iter()
        .map(|value| {
            let mut event = trimmed.clone();
            event.insert(path, value);
            event
        })
        .collect::<Vec<_>>();

    Ok(Value::Array(events))
}


struct EdgeStruct {
    left: String,
    action: String,
    right: String,
}

/*
  If receives @movie<-@acted_in<-@person
    Errors out if movie.id, person.id, acted_in or acted_in.id can't be found
    Then return
        RELATE {{movie.id}}<-acted_in<-{{person.id}} CONTENT {...acted_in}
  If receives @movie<-acted_in<-@person
    Errors out if movie.id or person.id can't be found
    if acted_in.id is not found then it sets it to [movie.id, person.id]
    Then return
        RELATE {{movie.id}}<-acted_in<-{{person.id}} CONTENT {...acted_in}
 */
#[inline]
fn create_edges(value: Value, ctx: &mut Context) -> Resolved {
    let edges = get_edges(value.to_string());

    let root = ctx
        .target()
        .target_get(&OwnedTargetPath::event_root())
        .expect("must never fail")
        .expect("always a value");

    let mut results = Vec::new();

    for edge in edges {
        let edge_struct = parse_edge(&edge)?;
        let left_id = get_vertex_id(&root, &edge_struct.left)?;
        let right_id = get_vertex_id(&root, &edge_struct.right)?;
        let action_content = get_action_content(&root, &edge_struct.action, &left_id, &right_id)?;

        let relate = format_relate(&edge, &edge_struct, &left_id, &right_id, &action_content);
        results.push(relate);
    }

    Ok(Value::Null)
}

fn parse_edge(edge: &str) -> Result<EdgeStruct, String> {
    let parts: Vec<&str> = RE_PARTS_REGEX
        .find_iter(edge)
        .map(|m| m.as_str())
        .collect();
    if parts.len() != 3 {
        return Err(format!("Invalid edge format: {}", edge));
    }

    Ok(EdgeStruct {
        left: parts[0].to_string(),
        action: parts[1].to_string(),
        right: parts[2].to_string(),
    })
}

fn get_vertex_id(root: &Value, vertex: &str) -> Result<Value, String> {
    extract_id(root, &format!("{}.id", &vertex[1..]).parse::<OwnedValuePath>().unwrap())
        .map_err(|_| format!("vertex {} can't be found", vertex))
}

fn get_action_content(
    root: &Value,
    action: &str,
    left_id: &Value,
    right_id: &Value,
) -> Result<std::collections::HashMap<String, Value>, String> {
    let mut action_content = std::collections::HashMap::new();
    let mut action_name = action.to_string();

    if action_name.starts_with('@') {
        action_name = action[1..].to_string();
        let action_value = extract_id(root, &action_name.parse::<OwnedValuePath>().unwrap())
            .unwrap_or(Value::Null);

        if let Value::Object(content) = action_value {
            action_content = content.into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect::<std::collections::HashMap<_, _>>();
            if !action_content.contains_key("id") {
                return Err(format!("node {} does not have an id", action));
            }
        } else {
            return Err(format!("node {} cannot be found", action));
        }
    } else {
        action_content.insert("id".to_string(), format!("[{}, {}]", left_id, right_id).into());
    }

    Ok(action_content)
}

fn format_relate(
    edge: &str,
    edge_struct: &EdgeStruct,
    left_id: &Value,
    right_id: &Value,
    action_content: &std::collections::HashMap<String, Value>,
) -> String {
    if edge.contains("<-") {
        format!(
            "RELATE {left_id}<-{}<-{right_id} CONTENT {:?}",
            edge_struct.action, action_content
        )
    } else {
        format!(
            "RELATE {left_id}->{}->{right_id} CONTENT {:?}",
            edge_struct.action, action_content
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CreateEdges;

impl Function for CreateEdges {
    fn identifier(&self) -> &'static str {
        "create_edges"
    }

    fn parameters(&self) -> &'static [Parameter] {
        &[
            Parameter {
                keyword: "value",
                kind: kind::BYTES,
                required: true,
            },
        ]
    }

    fn examples(&self) -> &'static [Example] {
        &[
            Example {
                title: "returns deleted field",
                source: r#"del({"foo": "bar"}.foo)"#,
                result: Ok("bar"),
            },
            Example {
                title: "returns null for unknown field",
                source: r#"del({"foo": "bar"}.baz)"#,
                result: Ok("null"),
            },
            Example {
                title: "external target",
                source: indoc! {r#"
                    . = { "foo": true, "bar": 10 }
                    del(.foo)
                    .
                "#},
                result: Ok(r#"{ "bar": 10 }"#),
            },
            Example {
                title: "variable",
                source: indoc! {r#"
                    var = { "foo": true, "bar": 10 }
                    del(var.foo)
                    var
                "#},
                result: Ok(r#"{ "bar": 10 }"#),
            },
            Example {
                title: "delete object field",
                source: indoc! {r#"
                    var = { "foo": {"nested": true}, "bar": 10 }
                    del(var.foo.nested, false)
                    var
                "#},
                result: Ok(r#"{ "foo": {}, "bar": 10 }"#),
            },
            Example {
                title: "compact object field",
                source: indoc! {r#"
                    var = { "foo": {"nested": true}, "bar": 10 }
                    del(var.foo.nested, true)
                    var
                "#},
                result: Ok(r#"{ "bar": 10 }"#),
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

        create_edges(value, ctx)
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

// #[cfg(test)]
// mod tests {
//     use super::*;
//     use vrl::btreemap;
//     use vrl::value;

//     #[test]
//     fn create_edges() {
//         let cases = vec![
//             (
//                 // String field exists
//                 btreemap! { "exists" => "value" },
//                 Ok(value!("value")),
//                 CreateEdgesFn::new("exists"),
//             ),
//             (
//                 // String field doesn't exist
//                 btreemap! { "exists" => "value" },
//                 Ok(value!(null)),
//                 CreateEdgesFn::new("does_not_exist"),
//             ),
//             (
//                 // Array field exists
//                 btreemap! { "exists" => value!([1, 2, 3]) },
//                 Ok(value!([1, 2, 3])),
//                 CreateEdgesFn::new("exists"),
//             ),
//             (
//                 // Null field exists
//                 btreemap! { "exists" => value!(null) },
//                 Ok(value!(null)),
//                 CreateEdgesFn::new("exists"),
//             ),
//             (
//                 // Map field exists
//                 btreemap! {"exists" => btreemap! { "foo" => "bar" }},
//                 Ok(value!(btreemap! {"foo" => "bar" })),
//                 CreateEdgesFn::new("exists"),
//             ),
//             (
//                 // Integer field exists
//                 btreemap! { "exists" => 127 },
//                 Ok(value!(127)),
//                 CreateEdgesFn::new("exists"),
//             ),
//             (
//                 // Array field exists
//                 btreemap! {"exists" => value!([1, 2, 3]) },
//                 Ok(value!(2)),
//                 CreateEdgesFn::new(".exists[1]"),
//             ),
//         ];
//         let tz = TimeZone::default();
//         for (object, exp, func) in cases {
//             let mut object: Value = object.into();
//             let mut runtime_state = state::RuntimeState::default();
//             let mut ctx = Context::new(&mut object, &mut runtime_state, &tz);
//             let got = func
//                 .resolve(&mut ctx)
//                 .map_err(|e| format!("{:#}", anyhow::anyhow!(e)));
//             assert_eq!(got, exp);
//         }
//     }
// }
