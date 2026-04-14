use super::compiler::{PatternCompiler, TriggerContext};
use crate::utils::parse_record_id;
use std::collections::HashMap;
use std::error::Error;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tracing::debug;

impl PatternCompiler {
    /// Load the per-pattern checkpoint from the database.
    /// Returns `None` on first run, for a new pattern, or if the table doesn't exist yet.
    async fn load_checkpoint(&self, db: &Surreal<Any>) -> Result<Option<i64>, Box<dyn Error>> {
        let key = format!("_checkpoint:p_{}", self.pattern_hash);
        let query = format!("SELECT ts FROM ONLY {key}");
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
    async fn save_checkpoint(&self, db: &Surreal<Any>, ts: i64) -> Result<(), Box<dyn Error>> {
        let key = format!("_checkpoint:p_{}", self.pattern_hash);
        // Ensure the table exists, then upsert the checkpoint record
        db.query("DEFINE TABLE IF NOT EXISTS _checkpoint SCHEMALESS")
            .await?;
        db.query(format!("UPSERT {key} SET ts = {ts}")).await?;
        Ok(())
    }

    /// Advance the checkpoint to "now" so that a subsequent `catch_up` only
    /// scans edges/vertices created after this point.
    pub async fn advance_checkpoint(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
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

    /// Sweep all edges, vertices, and standalone vertex-only patterns above the checkpoint,
    /// `check_edge` for each.  On first run (no checkpoint) sweeps everything.
    /// Returns the match outputs produced during the sweep.
    pub async fn catch_up(
        &self,
        db: &Surreal<Any>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
        let checkpoint = self.load_checkpoint(db).await?.unwrap_or(0);
        let mut results = Vec::new();

        // Edge sweep — process edges created after the checkpoint
        for table in self.input_edge_tables() {
            let query = format!(
                "SELECT *, meta::id(id) AS _edge_id FROM {table} WHERE created_at > {checkpoint}"
            );
            let edges: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
            for edge in &edges {
                let Some(in_id) = edge.get("in").and_then(|v| v.as_str()) else {
                    continue;
                };
                let Some(out_id) = edge.get("out").and_then(|v| v.as_str()) else {
                    continue;
                };
                let trigger = TriggerContext::EdgeTrigger { before_state: None };
                match self.check_edge(db, &table, in_id, out_id, trigger).await {
                    Ok(matches) => results.extend(matches),
                    Err(e) => debug!("catch_up edge sweep: check_edge failed: {e}"),
                }
            }
        }

        // Vertex sweep — process vertices updated after the checkpoint
        for (table, filter) in self.vertex_filter_entries() {
            let query =
                format!("SELECT * FROM {table} WHERE updated_at > {checkpoint} AND {filter}");
            let vertices: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
            for vertex in &vertices {
                let Some(id_val) = vertex.get("id") else {
                    continue;
                };
                let vertex_id = if let Some(s) = id_val.as_str() {
                    s.to_string()
                } else {
                    id_val.to_string()
                };
                match self.check_vertex(db, &vertex_id, None).await {
                    Ok(matches) => results.extend(matches),
                    Err(e) => debug!("catch_up vertex sweep: check_vertex failed: {e}"),
                }
            }
        }

        // Advance the checkpoint to now
        let now_result: Option<serde_json::Value> =
            db.query("RETURN time::nano()").await?.take(0)?;
        if let Some(now) = now_result.and_then(|v| v.as_i64()) {
            self.save_checkpoint(db, now).await?;
        }

        // b Standalone vertex-only pattern sweep
        for vp in &self.vertex_patterns {
            if let Some(ref filter) = vp.filter {
                let query = format!(
                    "SELECT * FROM {} WHERE updated_at > {checkpoint} AND {filter}",
                    vp.table
                );
                let vertices: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                for vertex in &vertices {
                    let Some(id_val) = vertex.get("id") else {
                        continue;
                    };
                    let vertex_id = if let Some(s) = id_val.as_str() {
                        s.to_string()
                    } else {
                        id_val.to_string()
                    };
                    match self.check_vertex(db, &vertex_id, None).await {
                        Ok(matches) => results.extend(matches),
                        Err(e) => debug!("catch_up vertex-only sweep: check_vertex failed: {e}"),
                    }
                }
            } else {
                // Vertex-only pattern without filter: any new/updated vertex matches
                let query = format!("SELECT * FROM {} WHERE updated_at > {checkpoint}", vp.table);
                let vertices: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                for vertex in &vertices {
                    let Some(id_val) = vertex.get("id") else {
                        continue;
                    };
                    let vertex_id = if let Some(s) = id_val.as_str() {
                        s.to_string()
                    } else {
                        id_val.to_string()
                    };
                    match self.check_vertex(db, &vertex_id, None).await {
                        Ok(matches) => results.extend(matches),
                        Err(e) => debug!("catch_up vertex-only sweep: check_vertex failed: {e}"),
                    }
                }
            }
        }

        Ok(results)
    }

    pub async fn query_results(
        &self,
        db: &Surreal<Any>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
        if !self.actions.is_empty() {
            let select = self.output_select_clause();
            let mut all = Vec::new();
            for action in &self.actions {
                let rows: Vec<serde_json::Value> = db
                    .query(format!("SELECT {select} FROM {}", action.edge))
                    .await?
                    .take(0)
                    .unwrap_or_default();
                all.extend(rows);
            }
            return Ok(all);
        }

        // If this is a vertex-only pattern (no edge patterns), query matching vertices
        if self.edge_patterns.is_empty() && !self.vertex_patterns.is_empty() {
            let mut results = Vec::new();
            for vp in &self.vertex_patterns {
                let query = if let Some(ref filter) = vp.filter {
                    format!("SELECT * FROM {} WHERE {filter}", vp.table)
                } else {
                    format!("SELECT * FROM {}", vp.table)
                };
                let rows: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                for row in &rows {
                    let Some(id_val) = row.get("id") else {
                        continue;
                    };
                    let vertex_id_str = if let Some(s) = id_val.as_str() {
                        s.to_string()
                    } else {
                        id_val.to_string()
                    };
                    let mut aliases = HashMap::new();
                    aliases.insert(vp.alias.clone(), parse_record_id(&vertex_id_str));
                    results.push(self.fetch_match_output(db, &aliases).await?);
                }
            }
            return Ok(results);
        }

        let edge_rows = self.collect_edge_rows(db).await?;
        let mut results = Vec::new();
        for aliases in self.find_all_matches(&edge_rows) {
            // Check vertex filters before including in results
            if !self.check_vertex_filters(db, &aliases).await? {
                continue;
            }
            results.push(self.fetch_match_output(db, &aliases).await?);
        }
        Ok(results)
    }
}
