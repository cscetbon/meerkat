use crate::graph::utils::filter_out_sub_objects;
use expression::Target;
use log::debug;
use vrl::{
    path::{OwnedTargetPath, OwnedValuePath},
    prelude::*,
};

fn create_vertex(path: &expression::Query, ctx: &mut Context) -> Resolved {
    debug!("[VRL] create_vertex: \n\tpath: {:?}", path);
    let lookup_buf = path.path();
    debug!("[VRL] create_vertex lookup_buf: {:?}", lookup_buf);

    if let Target::External(prefix) = path.target() {
        let vertex = ctx
            .target()
            .target_get(&OwnedTargetPath::root(*prefix))
            .expect("must never fail")
            .expect("always a value")
            .get(lookup_buf)
            .ok_or_else(|| ValueError::Expected {
                got: Kind::null(),
                expected: Kind::object(Collection::any()),
            })?
            .clone();
        if let Value::Object(map) = vertex {
            let id = map
                .get("id")
                .ok_or_else(|| "vertex does not have an id")?
                .as_str()
                .ok_or_else(|| "vertex id must be a string")?
                .to_string();
            let content = filter_out_sub_objects(map);

            let sql = format!(
                "CREATE {} CONTENT {}",
                id,
                serde_json::to_value(content).unwrap()
            );

            let mut empty_array = Value::Array(vec![]);
            let sql_queries = ctx
                .target_mut()
                .target_get_mut(&OwnedTargetPath::event(
                    "._meerkat_".parse::<OwnedValuePath>().unwrap(),
                ))?
                .unwrap_or(&mut empty_array);
            if let Value::Array(ref mut arr) = sql_queries {
                arr.push(Value::from(sql));
                debug!("[VRL] create_vertex sql_query:");
                for sql_query in arr.iter() {
                    debug!("[VRL] {}", sql_query.to_string());
                }
                return Ok(Value::Null);
            }
            return Err("sql entry must be an array".into());
        }
        return Err("vertex must be an object".into());
    }
    Err("only an existing path is expected".into())
}

#[derive(Clone, Copy, Debug)]
pub struct CreateVertex;

impl Function for CreateVertex {
    fn identifier(&self) -> &'static str {
        "create_vertex"
    }

    fn parameters(&self) -> &'static [Parameter] {
        &[Parameter {
            keyword: "path",
            kind: kind::ANY,
            required: true,
        }]
    }

    fn examples(&self) -> &'static [Example] {
        &[
            Example {
                title: "create vertex @movie",
                source: indoc! {r#"
                    .movie = {"id": "movie:1", "budget": 65000000, "revenue": 262797249, "year": 1995}
                    create_vertex(.movie)
                "#},
                result: Ok(
                    r#"{"movie": {"id": "movie:1", "budget": 65000000, "revenue": 262797249, "year": 1995}, "_sql": [
                        "CREATE movie:1 CONTENT {"budget": 65000000, "revenue": 262797249, "year": 1995}"
                    ]}"#,
                ),
            },
            Example {
                title: "fail to create vertex @movie without an id",
                source: indoc! {r#"
                    .movie = {"year": 1995}
                    create_vertex(.movie)
                "#},
                result: Err("vertex @movie does not have an id"),
            },
            Example {
                title: "fail to create vertex @movie if it's missing",
                source: indoc! {r#"
                    . = {}
                    create_vertex(.movie)
                "#},
                result: Err("vertex @movie can't be found"),
            },
        ]
    }

    fn compile(
        &self,
        _state: &state::TypeState,
        _ctx: &mut FunctionCompileContext,
        arguments: ArgumentList,
    ) -> Compiled {
        let path = arguments.required_query("path")?;
        Ok(CreateVertexFn { path }.as_expr())
    }
}

#[derive(Debug, Clone)]
struct CreateVertexFn {
    path: expression::Query,
}

impl FunctionExpression for CreateVertexFn {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        create_vertex(&self.path, ctx)
    }

    fn type_def(&self, _: &state::TypeState) -> TypeDef {
        TypeDef::bytes().fallible()
    }
}
