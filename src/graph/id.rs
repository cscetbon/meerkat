use std::collections::BTreeMap;
use tracing::debug;
use vrl::{compiler::expression::Expr, prelude::*};

fn record_id(label: String, ids: &Vec<expression::Expr>, ctx: &mut Context) -> Resolved {
    debug!("[VRL] record_id: \n\tlabel: {:?}\n\tids: {:?}", label, ids);
    let mut record_ids_values = vec![];
    for id in ids {
        let val: Value = match id {
            Expr::Query(query) => {
                if let Some(target_path) = query.external_path() {
                    ctx.target()
                        .target_get(&target_path)
                        .map_err(|err| format!("internal VRL library error: {err}"))?
                        .ok_or_else(|| format!("no value found at path: {:?}", target_path))?
                        .clone()
                } else if let Some(ident) = query.variable_ident() {
                    let path = query.path();
                    ctx.state()
                        .variable(ident)
                        .ok_or_else(|| format!("variable not found: {}", ident))?
                        .get(path)
                        .ok_or_else(|| format!("no value found at path: {}", path))?
                        .clone()
                } else {
                    return Err(format!(
                        "no valid path or variable identifier found for query: {:?}",
                        query
                    )
                    .into());
                }
            }
            Expr::Variable(variable) => variable
                .resolve(ctx)
                .map_err(|e| {
                    format!(
                        "error when trying to resolve variable {}: {:?}",
                        variable.ident(),
                        e
                    )
                })?
                .clone(),
            _ => {
                return Err(format!(
                    "no valid path or variable identifier found for id: {:?}",
                    id
                )
                .into());
            }
        };

        record_ids_values.push(val);
    }
    let record_ids_values = match record_ids_values.len() {
        1 => record_ids_values[0].clone(),
        _ => Value::Array(record_ids_values),
    };
    debug!(
        "[VRL] record_id: \n\tlabel: {:?}\n\tids: {:?}",
        label, record_ids_values
    );
    Ok(Value::Object(BTreeMap::from([(
        KeyString::from(label),
        record_ids_values,
    )])))
}

#[derive(Clone, Copy, Debug)]
pub struct RecordId;

impl Function for RecordId {
    fn identifier(&self) -> &'static str {
        "record_id"
    }

    fn usage(&self) -> &'static str {
        "Creates a SurrealDB record ID from a label and one or more key values."
    }

    fn category(&self) -> &'static str {
        Category::Convert.as_ref()
    }

    fn return_kind(&self) -> u16 {
        kind::OBJECT
    }

    fn parameters(&self) -> &'static [Parameter] {
        const PARAMETERS: &[Parameter] = &[
            Parameter::required("label", kind::BYTES, "The record table/label name."),
            Parameter::required("ids", kind::ARRAY, "Array of key values to form the record ID."),
        ];
        PARAMETERS
    }

    fn examples(&self) -> &'static [Example] {
        &[
            example! {
                title: "create a record_id with an id",
                source: indoc! {r#"
                    .p1 = 123
                    .node.id = record_id("node", [.p1])
                "#},
                result: Ok(r#"{"p1": 123, "node": {"id": "node:123"}}"#),
            },
            example! {
                title: "create a record_id with multiple ids of same type",
                source: indoc! {r#"
                    .p1 = 1
                    .p2 = 2
                    .node.id = record_id("node", [.p1, .p2])
                "#},
                result: Ok(r#"{"p1": 1, "p2": 2, "node": {"id": "node:[1, 2]"}}"#),
            },
            example! {
                title: "create a record_id with multiple ids of different types",
                source: indoc! {r#"
                    .p1 = "a"
                    .p2 = 10
                    .node.id = record_id("node", [.p1, .p2])
                "#},
                result: Ok(r#"{"p1": "a", "p2": 10, "node": {"id": "node:[\"a\", 10]"}}"#),
            },
            example! {
                title: "fail to create a record id with a non existing id",
                source: indoc! {r#"
                    .p1 = 10
                    .node.id = record_id("node", [.p1, .p2])
                "#},
                result: Err("only existing paths are expected"),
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
        let ids = arguments.required_array("ids")?;
        if ids.is_empty() {
            return Err(function::Error::InvalidArgument {
                keyword: "ids",
                value: "array cannot be empty".into(),
                error: r#""ids" array cannot be empty"#,
            }
            .into());
        }

        Ok(RecordIdFn { label, ids }.as_expr())
    }
}

#[derive(Debug, Clone)]
struct RecordIdFn {
    label: Box<dyn Expression>,
    ids: Vec<expression::Expr>,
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
