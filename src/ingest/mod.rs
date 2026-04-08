use std::collections::BTreeMap;
use tracing::{debug, error, warn};
use vrl::compiler::runtime::{Runtime, Terminate};
use vrl::compiler::{compile, Function, Program, TargetValue, TimeZone};
use vrl::diagnostic::{Diagnostic, DiagnosticMessage, Formatter};
use vrl::prelude::ExpressionError;
use vrl::value::{Secrets, Value};
mod utils;

use crate::graph;
use graph::{edges::CreateEdges, id::RecordId, vertex::CreateVertex};
use std::fmt;
use utils::{RE_EDGES, RE_VERTEX};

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
                let line = RE_VERTEX
                    .replace_all(line, "create_vertex!(.$1)")
                    .to_string();
                RE_EDGES
                    .replace_all(&line, "create_edges!(\"$1\")")
                    .to_string()
            })
            .collect::<Vec<String>>()
            .join("\n");

        debug!("\ncompiling this source code: \n{}\n\n", source_code);

        let program = compile(&source_code, &functions).map_err(|err| {
            error!("Error compiling program \n{}\n\n", source_code);
            for diagnostic in err {
                let formatted_error = Formatter::new(&source_code, diagnostic)
                    .colored()
                    .to_string();
                error!("{}", formatted_error);
            }
            "Error compiling program"
        })?;

        // Filter out VRL "unused result" warnings (code 900) for our custom
        // side-effect functions (create_vertex, create_edges) which VRL doesn't
        // recognize as having side effects.
        let real_warnings: Vec<_> = program
            .warnings
            .into_iter()
            .filter(|d| {
                !(d.code == 900
                    && d.message.contains("create_vertex")
                    || d.message.contains("create_edges"))
            })
            .collect();
        for w in &real_warnings {
            warn!("{w:?}");
        }

        Ok(Self {
            program: program.program,
            source_code: source_code.to_string(),
            runtime: Runtime::default(),
            timezone: TimeZone::default(),
        })
    }

    pub fn resolve(&mut self, event: serde_json::Value) -> Result<serde_json::Value, String> {
        let mut target_value = TargetValue {
            value: Value::from(event),
            metadata: Value::Object(BTreeMap::new()),
            secrets: Secrets::new(),
        };

        match self
            .runtime
            .resolve(&mut target_value, &self.program, &self.timezone)
        {
            Ok(_) => {
                debug!("resolved program: {}", target_value.value);
                Ok(target_value
                    .value
                    .try_into()
                    .map_err(|err: vrl::value::value::StdError| {
                        error!("Error converting value: {}", err);
                        err.to_string()
                    })?)
            }
            Err(Terminate::Abort(err)) => {
                debug!(
                    "aborting message: {}, event: {}",
                    self.fmt_err(err),
                    target_value.value
                );
                Ok(serde_json::Value::Null)
            }
            Err(Terminate::Error(err)) => Err(format!(
                "error resolving message: {}, event: {}",
                self.fmt_err(err),
                target_value.value
            )),
        }
    }

    fn fmt_err(&mut self, err: ExpressionError) -> String {
        Formatter::new(
            &self.source_code,
            Diagnostic::from(Box::new(err) as Box<dyn DiagnosticMessage>),
        )
        .colored()
        .to_string()
    }
}
