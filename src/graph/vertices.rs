use vrl::{
    path::{OwnedTargetPath, OwnedValuePath},
    prelude::*,
};

fn create_vertex(path: &expression::Query, ctx: &mut Context) -> Resolved {
    let lookup_buf = path.path();

    if let expression::Target::External(prefix) = path.target() {
        let target = ctx.target_mut();
        let root = target
            .target_get(&OwnedTargetPath::root(*prefix))
            .expect("must never fail")
            .expect("always a value");
        let vertex = root.get(lookup_buf).ok_or_else(|| ValueError::Expected {
            got: Kind::null(),
            expected: Kind::object(Collection::any()),
        })?;
        let vertex = vertex.clone();
        if let Value::Object(map) = vertex {
            let id = map.get("id").ok_or_else(|| "vertex does not have an id")?;
            // Does it have to be a string though ? record_id returns a string IIRC
            let id = id.as_str().ok_or_else(|| "vertex id must be a string")?;
            let sql = format!("CREATE {} CONTENT {:?}", id, map);

            let mut empty_array = Value::Array(vec![]);
            let sql_entry = target
                .target_get_mut(&OwnedTargetPath::event(
                    format!(".meerkat").parse::<OwnedValuePath>().unwrap(),
                ))?
                .unwrap_or(&mut empty_array);
            if let Value::Array(ref mut arr) = sql_entry {
                arr.push(Value::from(sql));
                return Ok(Value::Array(arr.clone()));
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
            kind: kind::ARRAY,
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
