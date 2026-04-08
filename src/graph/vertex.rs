use crate::graph::utils::remove_sub_objects;
use expression::Target;
use tracing::debug;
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
                .clone();
            let content = remove_sub_objects(map);

            let vertex = serde_json::json!({
                "id": id,
                "content": content,
            });

            let target = ctx.target_mut();
            let meerkat_path =
                OwnedTargetPath::event("._meerkat_.vertices".parse::<OwnedValuePath>().unwrap());
            if let Some(Value::Array(arr)) = target.target_get_mut(&meerkat_path)? {
                arr.push(Value::from(vertex));
                return Ok(Value::Null);
            }
            target.target_insert(&meerkat_path, Value::Array(vec![Value::from(vertex)]))?;
            return Ok(Value::Null);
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

    fn usage(&self) -> &'static str {
        "Marks a vertex object for insertion into the meerkat graph."
    }

    fn category(&self) -> &'static str {
        Category::Object.as_ref()
    }

    fn return_kind(&self) -> u16 {
        kind::NULL
    }

    fn parameters(&self) -> &'static [Parameter] {
        const PARAMETERS: &[Parameter] = &[Parameter::required(
            "path",
            kind::ANY,
            "Path to the vertex object containing an 'id' field.",
        )];
        PARAMETERS
    }

    fn examples(&self) -> &'static [Example] {
        &[
            example! {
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
            example! {
                title: "fail to create vertex @movie without an id",
                source: indoc! {r#"
                    .movie = {"year": 1995}
                    create_vertex(.movie)
                "#},
                result: Err("vertex @movie does not have an id"),
            },
            example! {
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
