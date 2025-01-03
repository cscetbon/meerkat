use vrl::{compiler::expression::Expr, prelude::*};

fn record_id(label: String, ids: &Vec<expression::Query>, ctx: &mut Context) -> Resolved {
    let record_ids_values: Result<Vec<_>, _> = ids
        .iter()
        .map(|id| {
            id.external_path()
                .ok_or_else(|| "path does not exist")
                .and_then(|target_path| {
                    ctx.target()
                        .target_get(&target_path)
                        .expect(format!("vertex not found at path {}", &target_path.path).as_str())
                        .map(|vertex| vertex.to_string())
                        .ok_or_else(|| "vertex not found at path")
                })
        })
        .collect();

    Ok(Value::Bytes(
        format!("{label}:{:?}", record_ids_values?).into(),
    ))
}

#[derive(Clone, Copy, Debug)]
pub struct RecordId;

impl Function for RecordId {
    fn identifier(&self) -> &'static str {
        "record_id"
    }

    fn parameters(&self) -> &'static [Parameter] {
        &[
            Parameter {
                keyword: "label",
                kind: kind::BYTES,
                required: true,
            },
            Parameter {
                keyword: "ids",
                kind: kind::ARRAY,
                required: true,
            },
        ]
    }

    fn examples(&self) -> &'static [Example] {
        &[
            Example {
                title: "create vertex @movie",
                source: indoc! {r#"
                    .movie = {"id": "movie:1", "budget": 65000000, "revenue": 262797249, "year": 1995}
                    record_id(.movie)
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
                    record_id(.movie)
                "#},
                result: Err("vertex @movie does not have an id"),
            },
            Example {
                title: "fail to create vertex @movie if it's missing",
                source: indoc! {r#"
                    . = {}
                    record_id(.movie)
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
        let label = arguments.required("label");
        let ids = arguments
            .required_array("ids")?
            .into_iter()
            .map(|expr| match expr {
                Expr::Query(query) => Ok(query),
                _ => return Err(format!("expected query but got expr {expr}")),
            })
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        Ok(RecordIdFn { label, ids }.as_expr())
    }
}

#[derive(Debug, Clone)]
struct RecordIdFn {
    label: Box<dyn Expression>,
    ids: Vec<expression::Query>,
}

impl FunctionExpression for RecordIdFn {
    fn resolve(&self, ctx: &mut Context) -> Resolved {
        let label = self.label.resolve(ctx)?.try_bytes_utf8_lossy()?.to_string();
        record_id(label, &self.ids, ctx)
    }

    fn type_def(&self, _: &state::TypeState) -> TypeDef {
        TypeDef::bytes().fallible()
    }
}
