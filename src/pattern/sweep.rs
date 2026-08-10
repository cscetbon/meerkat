use super::compiler::{PatternCompiler, TriggerContext};
use crate::utils::{parse_record_id, row_id_string};
use std::collections::HashMap;
use std::error::Error;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tracing::debug;

/// Run `futs` through a bounded `buffer_unordered`, capped at
/// [`crate::CHECKS_IN_FLIGHT`] — the same limit the live poller uses. Without
/// it, a full historical sweep (first run against a pre-populated DB, or a
/// pattern seen for the first time) would open one future per swept row,
/// tens of thousands in the worst case.
async fn run_bounded<F, T>(futs: Vec<F>) -> Vec<T>
where
    F: std::future::Future<Output = T>,
{
    use futures::stream::StreamExt as _;
    futures::stream::iter(futs)
        .buffer_unordered(crate::CHECKS_IN_FLIGHT)
        .collect()
        .await
}

impl PatternCompiler {
    /// Bare `created_at < w` predicate for the final-report watermark, or
    /// `None` when there's no watermark. Shared by every site that needs to
    /// restrict a query to rows that predate a given timestamp.
    pub(crate) fn watermark_predicate(before: Option<i64>) -> Option<String> {
        before.map(|w| format!("created_at < {w}"))
    }

    /// Render `predicate` as a standalone `WHERE` clause (leading space,
    /// keyword included), or an empty string when there's no predicate.
    pub(crate) fn where_clause(predicate: Option<&str>) -> String {
        match predicate {
            Some(p) => format!(" WHERE {p}"),
            None => String::new(),
        }
    }

    /// Load the per-pattern checkpoint from the database.
    /// Returns `None` on first run, for a new pattern, or if the table doesn't exist yet.
    async fn load_checkpoint(&self, db: &Surreal<Any>) -> Result<Option<i64>, Box<dyn Error + Send + Sync>> {
        let key = format!("_checkpoint:p_{}", self.pattern_hash);
        let query = format!("SELECT ts FROM ONLY {key}");
        crate::metrics::record_query();
        match db.query(&query).await {
            Ok(mut response) => {
                let result: Option<serde_json::Value> = response.take(0).unwrap_or(None);
                Ok(result.and_then(|v| v["ts"].as_i64()))
            }
            Err(_) => Ok(None), // Table doesn't exist yet → no checkpoint
        }
    }

    /// Save the per-pattern checkpoint to the database.
    /// Creates the `_checkpoint` table implicitly via UPSERT.
    async fn save_checkpoint(&self, db: &Surreal<Any>, ts: i64) -> Result<(), Box<dyn Error + Send + Sync>> {
        let key = format!("_checkpoint:p_{}", self.pattern_hash);
        // Ensure the table exists, then upsert the checkpoint record
        crate::metrics::record_query();
        db.query("DEFINE TABLE IF NOT EXISTS _checkpoint SCHEMALESS")
            .await?;
        crate::metrics::record_query();
        db.query(format!("UPSERT {key} SET ts = {ts}")).await?;
        Ok(())
    }

    /// Advance the checkpoint to "now" so that a subsequent `catch_up` only
    /// scans edges/vertices created after this point.
    pub async fn advance_checkpoint(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error + Send + Sync>> {
        crate::metrics::record_query();
        let now_result: Option<serde_json::Value> =
            db.query("RETURN time::nano()").await?.take(0)?;
        if let Some(now) = now_result.and_then(|v| v.as_i64()) {
            self.save_checkpoint(db, now).await?;
        }
        Ok(())
    }

    /// Returns the vertex filter table/filter pairs for use in vertex sweeps.
    /// Each entry is `(table_name, filter_expression)`.
    fn vertex_filter_entries(&self) -> Vec<(String, String)> {
        let mut entries = Vec::new();
        for ep in &self.edge_patterns {
            if let Some(ref f) = ep.v1_filter {
                entries.push((ep.v1_table.clone(), f.clone()));
            }
            if let Some(ref f) = ep.v2_filter {
                entries.push((ep.v2_table.clone(), f.clone()));
            }
        }

        entries.sort();
        entries.dedup();
        entries
    }

    /// Sweep a vertex table for rows updated after `checkpoint` (optionally
    /// narrowed by `filter`), running `check_vertex` concurrently on every
    /// match. Returns the match outputs produced.
    async fn sweep_vertex_table(
        &self,
        db: &Surreal<Any>,
        table: &str,
        checkpoint: i64,
        filter: Option<&str>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        let query = match filter {
            Some(f) => format!("SELECT id FROM {table} WHERE updated_at > {checkpoint} AND {f}"),
            None => format!("SELECT id FROM {table} WHERE updated_at > {checkpoint}"),
        };
        crate::metrics::record_query();
        let vertices: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
        let ids: Vec<String> = vertices.iter().filter_map(row_id_string).collect();
        let futs: Vec<_> = ids.iter().map(|id| self.check_vertex(db, id, None)).collect();
        let outcomes = run_bounded(futs).await;
        let mut results = Vec::new();
        for outcome in outcomes {
            match outcome {
                Ok(matches) => results.extend(matches),
                Err(e) => debug!("catch_up vertex sweep on {table}: check_vertex failed: {e}"),
            }
        }
        Ok(results)
    }

    /// Sweep all edges, vertices, and standalone vertex-only patterns above the checkpoint,
    /// `check_edge` for each.  On first run (no checkpoint) sweeps everything.
    /// Returns the match outputs produced during the sweep.
    pub async fn catch_up(
        &self,
        db: &Surreal<Any>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        let checkpoint = self.load_checkpoint(db).await?.unwrap_or(0);
        let mut results = Vec::new();

        // Edge sweep — process edges created after the checkpoint. Tables are
        // independent, so their SELECTs run concurrently and every table's
        // candidate edges land in one combined bounded fan-out below, instead
        // of draining one table's fan-out before the next table even starts.
        let tables = self.input_edge_tables();
        let per_table_edges: Vec<_> = futures::future::join_all(tables.iter().map(|table| {
            let table = table.clone();
            async move {
                let query = format!("SELECT in, out FROM {table} WHERE created_at > {checkpoint}");
                crate::metrics::record_query();
                let edges: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                Ok::<_, Box<dyn Error + Send + Sync>>((table, edges))
            }
        }))
        .await;

        let mut touched: Vec<(String, String, String)> = Vec::new();
        for result in per_table_edges {
            let (table, edges) = result?;
            for edge in &edges {
                let Some(in_id) = edge.get("in").and_then(|v| v.as_str()) else { continue };
                let Some(out_id) = edge.get("out").and_then(|v| v.as_str()) else { continue };
                touched.push((table.clone(), in_id.to_string(), out_id.to_string()));
            }
        }
        let futs: Vec<_> = touched
            .iter()
            .map(|(table, in_id, out_id)| {
                self.check_edge(db, table, in_id, out_id, TriggerContext::EdgeTrigger { before_state: None })
            })
            .collect();
        for outcome in run_bounded(futs).await {
            match outcome {
                Ok(matches) => results.extend(matches),
                Err(e) => debug!("catch_up edge sweep: check_edge failed: {e}"),
            }
        }

        // Vertex sweep — process vertices updated after the checkpoint, one
        // table's query/fan-out concurrent with the next's.
        let vertex_filters = self.vertex_filter_entries();
        let vertex_filter_results = futures::future::join_all(
            vertex_filters
                .iter()
                .map(|(table, filter)| self.sweep_vertex_table(db, table, checkpoint, Some(filter))),
        )
        .await;
        for r in vertex_filter_results {
            results.extend(r?);
        }

        // Advance the checkpoint to now
        self.advance_checkpoint(db).await?;

        // Standalone vertex-only pattern sweep
        let vertex_only_results = futures::future::join_all(
            self.vertex_patterns
                .iter()
                .map(|vp| self.sweep_vertex_table(db, &vp.table, checkpoint, vp.filter.as_deref())),
        )
        .await;
        for r in vertex_only_results {
            results.extend(r?);
        }

        Ok(results)
    }

    pub async fn query_results(
        &self,
        db: &Surreal<Any>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        // The complete result set, regardless of what's already been printed.
        self.query_results_before(db, None, false).await
    }

    /// As [`query_results`], but when `before` is set returns only matches
    /// that already existed at that watermark. `skip_already_reported`
    /// additionally excludes rows already marked in `_reported`.
    pub async fn query_results_before(
        &self,
        db: &Surreal<Any>,
        before: Option<i64>,
        skip_already_reported: bool,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        let ts_filter = Self::watermark_predicate(before);

        if !self.actions.is_empty() {
            let select = self.output_select_clause();
            let where_clause = Self::where_clause(ts_filter.as_deref());
            let mut all = Vec::new();
            for action in &self.actions {
                crate::metrics::record_query();
                // in/out key the _reported lookup below via match_key_from_ids
                // — the same derivation every other discovery path uses,
                // rather than a second, independent one built from the row's
                // own id. Both stripped before returning.
                let rows: Vec<serde_json::Value> = db
                    .query(format!("SELECT in, out, {select} FROM {}{where_clause}", action.edge))
                    .await?
                    .take(0)
                    .unwrap_or_default();
                for mut row in rows {
                    if skip_already_reported {
                        let ids = row
                            .get("in")
                            .and_then(|v| v.as_str())
                            .zip(row.get("out").and_then(|v| v.as_str()));
                        if let Some((in_id, out_id)) = ids {
                            // Recovers (from, to) from the stored edge's own
                            // (in, out) — `relate_endpoints` is self-inverse,
                            // so this is the exact reverse of how the write
                            // path derived (in, out) from (from, to).
                            let (from_id, to_id) = action.relate_endpoints(in_id, out_id);
                            let aliases = HashMap::from([
                                (action.from_alias.clone(), parse_record_id(from_id)),
                                (action.to_alias.clone(), parse_record_id(to_id)),
                            ]);
                            let key = self.match_key_from_ids(&aliases);
                            // Claims the key; defensively reports anything
                            // live/catch_up missed.
                            if !self.mark_reported(db, None, &key).await? {
                                continue;
                            }
                        }
                    }
                    if let Some(obj) = row.as_object_mut() {
                        obj.remove("in");
                        obj.remove("out");
                    }
                    all.push(row);
                }
            }
            return Ok(all);
        }

        // If this is a vertex-only pattern (no edge patterns), query matching vertices
        if self.edge_patterns.is_empty() && !self.vertex_patterns.is_empty() {
            let mut results = Vec::new();
            for vp in &self.vertex_patterns {
                let conds: Vec<&str> = vp
                    .filter
                    .as_deref()
                    .into_iter()
                    .chain(ts_filter.as_deref())
                    .collect();
                let query = if conds.is_empty() {
                    format!("SELECT * FROM {}", vp.table)
                } else {
                    format!("SELECT * FROM {} WHERE {}", vp.table, conds.join(" AND "))
                };
                crate::metrics::record_query();
                let rows: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                for row in &rows {
                    let Some(vertex_id_str) = row_id_string(row) else {
                        continue;
                    };
                    let mut aliases = HashMap::new();
                    aliases.insert(vp.alias.clone(), parse_record_id(&vertex_id_str));
                    if skip_already_reported && self.is_reported(db, &self.match_key_from_ids(&aliases)).await? {
                        continue;
                    }
                    results.push(self.apply_action_and_fetch_output(db, None, &aliases).await?);
                }
            }
            return Ok(results);
        }

        let edge_rows = self.collect_edge_rows(db, before).await?;
        let mut results = Vec::new();
        for aliases in self.find_all_matches(&edge_rows) {
            // Check vertex filters before including in results
            if !self.check_vertex_filters(db, None, &aliases).await? {
                continue;
            }
            if skip_already_reported && self.is_reported(db, &self.match_key_from_ids(&aliases)).await? {
                continue;
            }
            results.push(self.apply_action_and_fetch_output(db, None, &aliases).await?);
        }
        Ok(results)
    }
}
