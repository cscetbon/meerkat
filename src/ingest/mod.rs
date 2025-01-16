use log::{debug, warn};
use std::collections::BTreeMap;
use vrl::compiler::runtime::{Runtime, Terminate};
use vrl::compiler::{compile, Function, Program, TargetValue, TimeZone};
use vrl::prelude::ExpressionError;
use vrl::value::{Secrets, Value};
mod utils;

use crate::graph;
use graph::{edges::CreateEdges, id::RecordId, vertex::CreateVertex};
use utils::{re_edges, re_vertex};

use std::fmt;

pub struct CompiledProgram {
    program: Program,
    runtime: Runtime,
    source_code: String,
    timezone: TimeZone,
}

impl fmt::Display for CompiledProgram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.source_code)
    }
}

impl fmt::Debug for CompiledProgram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledProgram")
            .field("source_code", &self.source_code)
            .finish()
    }
}

impl CompiledProgram {
    pub fn new(source_code: &str, filter_condition: Option<&str>) -> Result<Self, String> {
        let mut functions = vrl::stdlib::all();
        functions.extend(vec![
            Box::new(CreateEdges) as Box<dyn Function>,
            Box::new(RecordId),
            Box::new(CreateVertex),
        ]);
        debug!("source code : \n{}", source_code);

        let mut load_content = "msg = .msg\ndel(.msg)".to_string();
        if let Some(filter) = filter_condition {
            let filter_code = format!("\nif !({}) {{ abort }}", filter);
            load_content.push_str(&format!("\n{filter_code}"));
        }
        load_content.push_str(&format!("\n{}", source_code));
        let source_code = load_content
            .lines()
            .map(|line| {
                let line = re_vertex
                    .replace_all(line, "create_vertex!(.$1)")
                    .to_string();
                re_edges
                    .replace_all(&line, "create_edges!(\"$1\")")
                    .to_string()
            })
            .collect::<Vec<String>>()
            .join("\n");

        debug!("\ncompiling this source code : \n{}\n\n", source_code);

        let program = compile(&source_code, &functions)
            .map_err(|diagnostics| format!("Error compiling program: {:?}", diagnostics))?;

        if !program.warnings.is_empty() {
            warn!("{:?}", program.warnings);
        }

        Ok(Self {
            program: program.program,
            source_code: source_code.to_string(),
            runtime: Runtime::default(),
            timezone: TimeZone::default(),
        })
    }

    pub fn resolve(&mut self, event: serde_json::Value) -> Result<Value, String> {
        let mut target_value = TargetValue {
            value: Value::from(event),
            metadata: Value::Object(BTreeMap::new()),
            secrets: Secrets::new(),
        };

        self.runtime
            .resolve(&mut target_value, &self.program, &self.timezone)
            .map_err(|e| match e {
                Terminate::Abort { .. } => "The statement has been aborted".to_string(),
                Terminate::Error(ExpressionError::Error {
                    message, labels, ..
                }) => {
                    if let Some(span) = labels
                        .iter()
                        .find(|label| label.primary)
                        .map(|label| label.span)
                    {
                        let start = span.start();
                        let end = span.end();
                        let mut line_start = start;
                        let mut line_end = end;

                        while line_start > 0 && self.source_code.as_bytes()[line_start - 1] != b'\n'
                        {
                            line_start -= 1;
                        }
                        while line_end < self.source_code.len()
                            && self.source_code.as_bytes()[line_end] != b'\n'
                        {
                            line_end += 1;
                        }

                        let line = &self.source_code[line_start..line_end];
                        let mut caret_line = String::new();
                        for _ in line_start..start {
                            caret_line.push(' ');
                        }
                        for _ in start..end {
                            caret_line.push('^');
                        }

                        format!(
                            "Error resolving event: {}\n{}\n{} {}",
                            message,
                            line,
                            caret_line,
                            labels
                                .iter()
                                .find(|label| label.primary)
                                .map(|label| &label.message)
                                .unwrap_or(&"".to_string())
                        )
                    } else {
                        format!("Error resolving event: {}", message)
                    }
                }
                _ => format!("Error resolving event: {:?}", e),
            })?;

        Ok(target_value.value)
    }
}
