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
use utils::{RE_EDGES, RE_VERTEX};

/// A conservative, hand-parsed subset of VRL boolean filter expressions,
/// recognised at `CompiledProgram::new` time and evaluated directly against
/// the incoming `serde_json::Value` — see Task 1 of `OPTIMIZATION_PLAN.md`.
/// This exists purely as a cheap *pre*-filter: `resolve` still runs the full
/// VRL program (with the filter inlined as `if !(<filter>) { abort }`)
/// exactly as before, so this can only ever save work, never change the
/// answer. When `FastFilter::parse` recognises the shape, `resolve` checks
/// it first and returns `Ok(None)` on a definite reject without ever
/// building the `vrl::Value` target (the deep tree conversion that a profile
/// showed as ~44% of `resolve`'s cost). Anything outside the recognised
/// grammar returns `None` from `parse` and `resolve` falls through to the
/// full VRL path, unchanged.
///
/// Recognised grammar (a strict subset of the general filter expression):
/// ```text
/// cmp  := "msg" "." IDENT ("==" | "!=") LITERAL
/// and  := cmp ("&&" cmp)*
/// expr := and ("||" and)*
/// ```
/// `&&` binds tighter than `||`, matching VRL/most C-like languages. LITERAL
/// is a JSON scalar: a quoted string (no escapes), integer/float, `true`,
/// `false`, or `null`. Anything else — field chains like `msg.a.b`,
/// parenthesised sub-expressions, function calls, non-scalar literals, other
/// operators, quoted-string escapes — fails to parse, and the caller must
/// treat that as "fall through to full VRL," never as a rejection signal.
#[derive(Debug, Clone, PartialEq)]
enum FastFilter {
    Cmp {
        field: String,
        negate: bool,
        value: serde_json::Value,
    },
    And(Box<FastFilter>, Box<FastFilter>),
    Or(Box<FastFilter>, Box<FastFilter>),
}

impl FastFilter {
    /// Try to parse `src` as the grammar documented on this type. Returns
    /// `None` (never an error) on anything unrecognised, including trailing
    /// input after a valid prefix.
    fn parse(src: &str) -> Option<Self> {
        let mut p = FilterParser { s: src.as_bytes(), pos: 0 };
        let expr = p.parse_or()?;
        p.skip_ws();
        if p.pos != p.s.len() {
            return None; // trailing garbage the grammar doesn't cover
        }
        Some(expr)
    }

    /// Evaluate against the raw incoming event (not the VRL-wrapped `msg`
    /// object — `field` is looked up directly on `event`, mirroring how the
    /// real filter's `msg.FIELD` reads the same value inside VRL). `true`
    /// means the row passes the recognised subset of the filter; `false` is
    /// a definite reject, matching what the full VRL filter would also
    /// decide for these shapes.
    fn eval(&self, event: &serde_json::Value) -> bool {
        match self {
            FastFilter::Cmp { field, negate, value } => {
                let actual = event.get(field).unwrap_or(&serde_json::Value::Null);
                let eq = actual == value;
                if *negate { !eq } else { eq }
            }
            FastFilter::And(a, b) => a.eval(event) && b.eval(event),
            FastFilter::Or(a, b) => a.eval(event) || b.eval(event),
        }
    }
}

/// Minimal hand-rolled recursive-descent parser backing [`FastFilter::parse`].
/// No tokenizer pass — small enough grammar that scanning bytes directly is
/// clearer than building a token vector first.
struct FilterParser<'a> {
    s: &'a [u8],
    pos: usize,
}

impl<'a> FilterParser<'a> {
    fn skip_ws(&mut self) {
        self.pos = self.s.len() - self.s[self.pos..].trim_ascii_start().len();
    }

    fn peek_str(&mut self, tok: &str) -> bool {
        self.skip_ws();
        self.s[self.pos..].starts_with(tok.as_bytes())
    }

    fn eat_str(&mut self, tok: &str) -> bool {
        if self.peek_str(tok) {
            self.pos += tok.len();
            true
        } else {
            false
        }
    }

    fn parse_or(&mut self) -> Option<FastFilter> {
        let mut lhs = self.parse_and()?;
        while self.eat_str("||") {
            let rhs = self.parse_and()?;
            lhs = FastFilter::Or(Box::new(lhs), Box::new(rhs));
        }
        Some(lhs)
    }

    fn parse_and(&mut self) -> Option<FastFilter> {
        let mut lhs = self.parse_cmp()?;
        while self.eat_str("&&") {
            let rhs = self.parse_cmp()?;
            lhs = FastFilter::And(Box::new(lhs), Box::new(rhs));
        }
        Some(lhs)
    }

    fn parse_ident(&mut self) -> Option<&'a str> {
        self.skip_ws();
        let start = self.pos;
        let first = *self.s.get(self.pos)? as char;
        if !(first.is_ascii_alphabetic() || first == '_') {
            return None;
        }
        self.pos += 1;
        while let Some(&b) = self.s.get(self.pos) {
            let c = b as char;
            if c.is_ascii_alphanumeric() || c == '_' {
                self.pos += 1;
            } else {
                break;
            }
        }
        std::str::from_utf8(&self.s[start..self.pos]).ok()
    }

    fn parse_cmp(&mut self) -> Option<FastFilter> {
        if self.parse_ident()? != "msg" {
            return None;
        }
        if !self.eat_str(".") {
            return None;
        }
        let field = self.parse_ident()?.to_string();
        // A further `.` means a deeper field chain (`msg.a.b`), which is
        // outside the recognised grammar — bail out rather than guess.
        if self.peek_str(".") {
            return None;
        }
        let negate = if self.eat_str("==") {
            false
        } else if self.eat_str("!=") {
            true
        } else {
            return None;
        };
        let value = self.parse_literal()?;
        Some(FastFilter::Cmp { field, negate, value })
    }

    fn parse_literal(&mut self) -> Option<serde_json::Value> {
        self.skip_ws();
        let c = *self.s.get(self.pos)? as char;
        if c == '"' || c == '\'' {
            return self.parse_string_literal(c);
        }
        if self.eat_str("true") {
            return Some(serde_json::Value::Bool(true));
        }
        if self.eat_str("false") {
            return Some(serde_json::Value::Bool(false));
        }
        if self.eat_str("null") {
            return Some(serde_json::Value::Null);
        }
        self.parse_number_literal()
    }

    fn parse_string_literal(&mut self, quote: char) -> Option<serde_json::Value> {
        self.pos += 1; // opening quote
        let start = self.pos;
        loop {
            let b = *self.s.get(self.pos)?;
            if b as char == quote {
                break;
            }
            // No escape handling: a backslash means this literal is outside
            // the common shape this grammar targets, so bail out rather than
            // risk mis-decoding it.
            if b == b'\\' {
                return None;
            }
            self.pos += 1;
        }
        let text = std::str::from_utf8(&self.s[start..self.pos]).ok()?.to_string();
        self.pos += 1; // closing quote
        Some(serde_json::Value::String(text))
    }

    fn parse_number_literal(&mut self) -> Option<serde_json::Value> {
        let start = self.pos;
        if self.s.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while matches!(self.s.get(self.pos), Some(b) if b.is_ascii_digit()) {
            self.pos += 1;
        }
        if self.pos == digits_start {
            self.pos = start;
            return None;
        }
        if self.s.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while matches!(self.s.get(self.pos), Some(b) if b.is_ascii_digit()) {
                self.pos += 1;
            }
            if self.pos == frac_start {
                self.pos = start;
                return None;
            }
        }
        let text = std::str::from_utf8(&self.s[start..self.pos]).ok()?;
        serde_json::from_str(text).ok()
    }
}

pub struct CompiledProgram {
    program: Program,
    runtime: Runtime,
    source_code: String,
    timezone: TimeZone,
    /// Cheap pre-filter recognised from the source `filter_condition` (see
    /// `FastFilter`), or `None` if the filter's shape wasn't recognised (or
    /// there was no filter at all). Only ever used to short-circuit a
    /// definite reject in `resolve`; the VRL-inlined filter remains
    /// authoritative regardless.
    fast_filter: Option<FastFilter>,
}

impl CompiledProgram {
    pub fn new(source_code: &str, filter_condition: Option<&str>) -> Result<Self, String> {
        // Try the cheap pre-filter first; unrecognised shapes just leave
        // `fast_filter` as `None`, and `resolve` always falls through to the
        // authoritative VRL-inlined filter below regardless of this result.
        let fast_filter = filter_condition.and_then(FastFilter::parse);

        let mut functions = vrl::stdlib::all();
        functions.extend([
            Box::new(CreateEdges) as Box<dyn Function>,
            Box::new(RecordId),
            Box::new(CreateVertex),
        ]);
        debug!("source code:\n{source_code}");

        let filter_line = filter_condition
            .map(|filter| format!("\nif !({filter}) {{ abort }}"))
            .unwrap_or_default();
        let code = format!("msg = .msg\ndel(.msg){filter_line}\n{source_code}");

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
            fast_filter,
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
        // Cheap pre-filter: on a definite reject, skip building the
        // `vrl::Value` target (and the VRL runtime call) entirely. The
        // VRL-inlined `if !(<filter>) { abort }` below is still the
        // authoritative check and still runs on anything that passes here
        // (or wasn't recognised in the first place), so this can only save
        // work, never change the answer.
        if let Some(ff) = &self.fast_filter
            && !ff.eval(event)
        {
            debug!("fast-reject: filtered by pre-filter, event: {event}");
            return Ok(None);
        }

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
                target
                    .value
                    .as_object_mut()
                    .and_then(|o| o.remove("_meerkat_"))
                    .map(|v| v.try_into().map_err(|e: vrl::value::value::StdError| e.to_string()))
                    .transpose()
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

#[cfg(test)]
impl CompiledProgram {
    /// Test-only constructor that compiles exactly like `new`, but always
    /// forces `fast_filter` to `None` afterwards, so every row goes through
    /// the full, authoritative VRL path (the `if !(<filter>) { abort }`
    /// inlined into the program). Used to assert the fast-reject parser's
    /// decisions agree with the real VRL filter across a fixture of rows —
    /// see `tests::fast_filter_matches_full_vrl_*` below.
    fn new_full_vrl_only(source_code: &str, filter_condition: Option<&str>) -> Result<Self, String> {
        let mut program = Self::new(source_code, filter_condition)?;
        program.fast_filter = None;
        Ok(program)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Always creates exactly one vertex when the filter doesn't abort, so
    /// `resolve`'s `Some`/`None` result is an unambiguous accept/reject
    /// signal for the fixture rows below (every fixture row includes an
    /// `Id` field so `record_id!` never itself errors).
    const LOAD: &str = ".id = record_id!(\"test\", [msg.Id])\n+ @";

    fn fixture_rows() -> Vec<serde_json::Value> {
        vec![
            serde_json::json!({"Id": 1, "Entity": "Person", "Age": 30, "Work": "Acting"}),
            serde_json::json!({"Id": 2, "Entity": "Person", "Age": 25, "Work": "Directing"}),
            serde_json::json!({"Id": 3, "Entity": "Movie", "Age": 30, "Work": "Acting"}),
            serde_json::json!({"Id": 4, "Entity": "Movie", "Age": 25, "Work": "Directing"}),
            serde_json::json!({"Id": 5, "Entity": "Person"}),
            serde_json::json!({"Id": 6, "Age": 30}),
            serde_json::json!({"Id": 7}),
            serde_json::json!({"Id": 8, "Entity": "Join", "Work": "Acting"}),
            serde_json::json!({"Id": 9, "Entity": "Join", "Work": "Directing"}),
            serde_json::json!({"Id": 10, "Entity": "Person", "Age": "30"}),
        ]
    }

    /// Assert that, for every fixture row, the fast-reject path (a real
    /// `CompiledProgram` that recognised and installed a `FastFilter`) and
    /// the full-VRL-only path (`new_full_vrl_only`, same source/filter, fast
    /// path forced off) reach the same accept/reject decision.
    fn assert_fast_matches_full(filter: &str) {
        let mut fast = CompiledProgram::new(LOAD, Some(filter)).expect("fast program compiles");
        assert!(
            fast.fast_filter.is_some(),
            "expected filter `{filter}` to be recognised by the fast-reject parser"
        );
        let mut full =
            CompiledProgram::new_full_vrl_only(LOAD, Some(filter)).expect("full program compiles");

        for row in fixture_rows() {
            let fast_accept = fast
                .resolve(&row)
                .unwrap_or_else(|e| panic!("fast path errored on {row}: {e}"))
                .is_some();
            let full_accept = full
                .resolve(&row)
                .unwrap_or_else(|e| panic!("full VRL path errored on {row}: {e}"))
                .is_some();
            assert_eq!(
                fast_accept, full_accept,
                "fast-reject and full VRL disagreed for filter `{filter}` on row {row}"
            );
        }
    }

    #[test]
    fn fast_filter_matches_full_vrl_eq() {
        assert_fast_matches_full(r#"msg.Entity == "Person""#);
    }

    #[test]
    fn fast_filter_matches_full_vrl_ne() {
        assert_fast_matches_full(r#"msg.Entity != "Person""#);
    }

    #[test]
    fn fast_filter_matches_full_vrl_and() {
        assert_fast_matches_full(r#"msg.Entity == "Join" && msg.Work == "Acting""#);
    }

    #[test]
    fn fast_filter_matches_full_vrl_or() {
        assert_fast_matches_full(r#"msg.Entity == "Person" || msg.Entity == "Movie""#);
    }

    #[test]
    fn fast_filter_matches_full_vrl_mixed_precedence() {
        // && should bind tighter than ||, same as VRL.
        assert_fast_matches_full(
            r#"msg.Entity == "Movie" || msg.Entity == "Join" && msg.Work == "Acting""#,
        );
    }

    #[test]
    fn fast_filter_type_mismatch_is_not_equal() {
        // Row 10 has Age as a string "30", not a number — exercises that the
        // fast path's type-sensitive equality agrees with VRL's.
        assert_fast_matches_full(r#"msg.Age == 30"#);
    }

    #[test]
    fn unrecognised_filter_shapes_fall_through_to_full_vrl() {
        for filter in [
            r#"(msg.Entity == "Person")"#,
            r#"!(msg.Entity == "Person")"#,
            r#"msg.Entity == "Person" && true"#,
            r#"msg.a.b == "x""#,
        ] {
            let program =
                CompiledProgram::new(LOAD, Some(filter)).expect("program compiles despite unrecognised filter shape");
            assert!(
                program.fast_filter.is_none(),
                "expected filter `{filter}` NOT to be recognised by the fast-reject parser"
            );
        }
    }

    #[test]
    fn fast_filter_parse_rejects_trailing_garbage() {
        assert!(FastFilter::parse(r#"msg.Entity == "Person" extra"#).is_none());
    }
}
