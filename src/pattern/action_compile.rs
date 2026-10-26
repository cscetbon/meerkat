use super::compiler::PatternCompiler;
use std::collections::HashMap;
use crate::utils::BoxError;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::{RecordId, ToSql};
use crate::coalesce::{Coalescer, Take};

impl PatternCompiler {
    /// Build the `RETURN` object for a match: `{ alias: value, ... }` when
    /// there's no output projection (`content` is `None`), else the compiled
    /// output object (a bare `{ ... }` expression, no `CONTENT` keyword).
    pub(crate) fn build_return_obj(alias_map: &HashMap<String, String>, content: Option<&str>) -> String {
        match content {
            None => format!(
                "{{ {} }}",
                alias_map
                    .iter()
                    .map(|(a, v)| format!("{a}: {v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Some(obj) => obj.to_string(),
        }
    }

    /// Deterministic identity for a match, independent of which run found it.
    fn match_key(&self, alias_map: &HashMap<String, String>) -> String {
        if let Some(action) = self.actions.first() {
            let from_val = &alias_map[&action.from_alias];
            let to_val = &alias_map[&action.to_alias];
            format!("{}:[{}, {}]", action.edge, from_val, to_val)
        } else {
            let mut pairs: Vec<_> = alias_map.iter().collect();
            pairs.sort_by_key(|(a, _)| a.as_str());
            pairs
                .iter()
                .map(|(a, v)| format!("{a}={v}"))
                .collect::<Vec<_>>()
                .join(",")
        }
    }

    /// Atomically claims `key` as reported; `true` only the first time.
    pub(crate) async fn mark_reported(
        &self,
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        key: &str,
    ) -> Result<bool, BoxError> {
        let key_literal = serde_json::to_string(key)?;
        let stmt = format!(
            "UPSERT _reported:['p_{}', {key_literal}] SET reported = true RETURN BEFORE",
            self.pattern_hash
        );

        let before = if let Some(c) = coalescer {
            c.query(vec![stmt], 0, Take::Single).await
        } else {
            crate::metrics::record_query();
            db.query(&stmt)
                .await?
                .take::<Option<serde_json::Value>>(0)?
                .unwrap_or(serde_json::Value::Null)
        };

        Ok(before["reported"] != true)
    }

    /// Read-only check for `key`, without claiming it. When `coalescer` is
    /// supplied, the lookup is folded into the coalescer's shared batches
    /// instead of costing its own round trip.
    pub(crate) async fn is_reported(
        &self,
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        key: &str,
    ) -> Result<bool, BoxError> {
        let key_literal = serde_json::to_string(key)?;
        let stmt = format!(
            "SELECT reported FROM ONLY _reported:['p_{}', {key_literal}]",
            self.pattern_hash
        );

        let reported = if let Some(c) = coalescer {
            Some(c.query(vec![stmt], 0, Take::Single).await).filter(|v| !v.is_null())
        } else {
            crate::metrics::record_query();
            db.query(&stmt).await?.take(0).unwrap_or(None)
        };
        Ok(reported.is_some_and(|v| v["reported"] == true))
    }

    /// Same as [`Self::match_key`], from a `RecordId`-typed alias map.
    pub(crate) fn match_key_from_ids(&self, alias_values: &HashMap<String, RecordId>) -> String {
        let alias_map: HashMap<_, _> = alias_values
            .iter()
            .map(|(a, id)| (a.clone(), id.to_sql()))
            .collect();
        self.match_key(&alias_map)
    }

    /// Runs the pattern's actions and fetches match output in one round trip:
    /// separate queries would each re-evaluate the same per-alias SELECT prelude.
    /// Always runs, regardless of whether this match was already reported —
    /// see [`Self::apply_action_and_fetch_output_if_new`] for that variant.
    pub(crate) async fn apply_action_and_fetch_output(
        &self,
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        alias_values: &HashMap<String, RecordId>,
    ) -> Result<serde_json::Value, BoxError> {
        // Record IDs are rendered into the statement rather than bound. Bound
        // names like $alias_s are per-call, so they would collide when several
        // matches share a coalesced batch; inlining is also what the rest of
        // the matching code already does.
        let alias_map: HashMap<_, _> = alias_values
            .iter()
            .map(|(a, id)| (a.clone(), id.to_sql()))
            .collect();

        let (content_lets, content) = self.compile_content(&alias_map);
        let content_clause = match &content {
            Some(obj) => format!(" CONTENT {obj}"),
            None => String::new(),
        };

        let mut stmts = content_lets;
        for action in &self.actions {
            let from_val = alias_map
                .get(&action.from_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.from_alias));
            let to_val = alias_map
                .get(&action.to_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.to_alias));
            // Swaps for a reverse-arrow action (`to<-edge<-from`) so the
            // created edge points the way the arrow visually indicates.
            let (rel_from, rel_to) = action.relate_endpoints(from_val, to_val);
            // OR UPDATE: this action's idempotency relies on re-relating
            // an existing deterministic ID updating rather than erroring.
            stmts.push(format!(
                "RELATE OR UPDATE {rel_from}->{edge}:[{rel_from}, {rel_to}]->{rel_to}{content_clause}",
                edge = action.edge,
            ));
        }

        let return_obj = Self::build_return_obj(&alias_map, content.as_deref());
        stmts.push(format!("RETURN {return_obj}"));
        let return_idx = stmts.len() - 1;

        if let Some(c) = coalescer {
            return Ok(c.query(stmts, return_idx, Take::Single).await);
        }

        crate::metrics::record_query();
        let row: Option<serde_json::Value> =
            db.query(stmts.join(";\n")).await?.take(return_idx)?;
        Ok(row.unwrap_or(serde_json::Value::Null))
    }

    /// As [`Self::apply_action_and_fetch_output`], but `None` if this match
    /// (in this run or a previous one) was already reported.
    pub(crate) async fn apply_action_and_fetch_output_if_new(
        &self,
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        alias_values: &HashMap<String, RecordId>,
    ) -> Result<Option<serde_json::Value>, BoxError> {
        let key = self.match_key_from_ids(alias_values);
        if !self.mark_reported(db, coalescer, &key).await? {
            return Ok(None);
        }
        Ok(Some(
            self.apply_action_and_fetch_output(db, coalescer, alias_values)
                .await?,
        ))
    }

    pub fn action_tables(&self) -> Vec<String> {
        self.actions.iter().map(|a| a.edge.clone()).collect()
    }

    pub(crate) fn output_select_clause(&self) -> String {
        let exprs = self.output_select_expr();
        if exprs.is_empty() {
            "*".to_string()
        } else {
            exprs.join(", ")
        }
    }

    pub fn output_select_expr(&self) -> Vec<String> {
        self.outputs
            .iter()
            .flat_map(|o| {
                o.fields.iter().map(|(field, rename)| {
                    if field == "id" {
                        format!("<string>{rename} as {rename}")
                    } else {
                        rename.clone()
                    }
                })
            })
            .collect()
    }

    /// Returns the `LET` statements needed to fetch output fields, plus the
    /// bare output object expression (`{ field: value, ... }`, no `CONTENT`
    /// keyword) — or `None` when there's no output projection at all.
    pub(crate) fn compile_content(
        &self,
        alias_map: &HashMap<String, String>,
    ) -> (Vec<String>, Option<String>) {
        if self.outputs.is_empty() {
            return (vec![], None);
        }

        let mut let_lines = Vec::new();
        let mut content_fields = Vec::new();

        for output in &self.outputs {
            let alias_var = alias_map
                .get(&output.alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in output", output.alias));

            let fetch_fields: Vec<&str> = output
                .fields
                .iter()
                .filter(|(f, _)| f != "id")
                .map(|(f, _)| f.as_str())
                .collect();

            if !fetch_fields.is_empty() {
                let data_var = format!("$data_{}", output.alias);
                let_lines.push(format!(
                    "LET {data_var} = (SELECT {} FROM ONLY {alias_var})",
                    fetch_fields.join(", ")
                ));
                for (field, rename) in &output.fields {
                    content_fields.push(if field == "id" {
                        format!("{rename}: {alias_var}")
                    } else {
                        format!("{rename}: {data_var}.{field}")
                    });
                }
            } else {
                for (_, rename) in &output.fields {
                    content_fields.push(format!("{rename}: {alias_var}"));
                }
            }
        }

        (
            let_lines,
            Some(format!("{{ {} }}", content_fields.join(", "))),
        )
    }
}
