use std::collections::BTreeMap;
use tracing::{debug, error, warn};
use vrl::compiler::runtime::{Runtime, Terminate};
use vrl::compiler::{compile, Function, Program, TargetValue, TimeZone};
use vrl::diagnostic::{Diagnostic, DiagnosticMessage, Formatter};
use vrl::prelude::ExpressionError;
use vrl::value::{KeyString, Secrets, Value};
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
        debug!("source code:\n{source_code}");

        let mut code = "msg = .msg\ndel(.msg)".to_string();
        if let Some(filter) = filter_condition {
            code.push_str(&format!("\nif !({filter}) {{ abort }}"));
        }
        code.push_str(&format!("\n{source_code}"));

        let source_code = code.lines()
            .map(|line| {
                RE_EDGES.replace_all(
                    &RE_VERTEX.replace_all(line, "create_vertex!(.$1)"),
                    r#"create_edges!("$1")"#,
                ).to_string()
            })
            .collect::<Vec<_>>()
            .join("\n");

        debug!("\ncompiling:\n{source_code}\n");

        let program = compile(&source_code, &functions).map_err(|diagnostics| {
            error!("Error compiling program:\n{source_code}\n");
            for d in diagnostics {
                error!("{}", Formatter::new(&source_code, d).colored().to_string());
            }
            "Error compiling program"
        })?;

        program.warnings.into_iter()
            .filter(|d| !(d.code == 900 && (d.message.contains("create_vertex") || d.message.contains("create_edges"))))
            .for_each(|w| warn!("{w:?}"));

        Ok(Self {
            program: program.program,
            source_code,
            runtime: Runtime::default(),
            timezone: TimeZone::default(),
        })
    }

    /// Runs the compiled program against one input row and returns only the
    /// `_meerkat_` subtree the caller actually needs (or `None` if the row
    /// was filtered/aborted, or produced no vertices/edges).
    ///
    /// Takes `event` by reference (the raw row, not a pre-built `{"msg":
    /// ...}` wrapper) so a caller holding an `Arc<serde_json::Value>` never
    /// has to clone/re-serialize the whole row just to hand it over — the
    /// `msg` wrapper is built here, directly from the reference, via VRL's
    /// `Value: From<&serde_json::Value>` conversion.
    pub fn resolve(&mut self, event: &serde_json::Value) -> Result<Option<serde_json::Value>, String> {
        let mut root: BTreeMap<KeyString, Value> = BTreeMap::new();
        root.insert(KeyString::from("msg"), Value::from(event));
        let mut target = TargetValue {
            value: Value::Object(root),
            metadata: Value::Object(BTreeMap::new()),
            secrets: Secrets::new(),
        };
        match self.runtime.resolve(&mut target, &self.program, &self.timezone) {
            Ok(_) => {
                debug!("resolved program: {}", target.value);
                // Extracted (not cloned then indexed) so the conversion to
                // serde_json below only walks the subtree the caller reads,
                // not every other top-level field the VRL script wrote.
                match target
                    .value
                    .as_object_mut()
                    .and_then(|o| o.remove("_meerkat_"))
                {
                    Some(v) => v
                        .try_into()
                        .map(Some)
                        .map_err(|e: vrl::value::value::StdError| e.to_string()),
                    None => Ok(None),
                }
            }
            Err(Terminate::Abort(err)) => {
                debug!("aborting message: {}, event: {}", self.fmt_err(err), target.value);
                Ok(None)
            }
            Err(Terminate::Error(err)) => Err(format!(
                "error resolving message: {}, event: {}",
                self.fmt_err(err), target.value
            )),
        }
    }

    fn fmt_err(&mut self, err: ExpressionError) -> String {
        Formatter::new(
            &self.source_code,
            Diagnostic::from(Box::new(err) as Box<dyn DiagnosticMessage>),
        )
        .to_string()
    }
}
