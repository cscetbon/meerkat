use super::compiler::{PatternCompiler, TriggerContext};
use crate::coalesce::{Coalescer, Take};
use super::matching::types::Direction;
use crate::utils::{is_absent_or_null, parse_record_id};
use std::collections::HashMap;
use std::error::Error;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::{RecordId, ToSql};
use tracing::debug;

impl PatternCompiler {
    pub(crate) async fn check_vertex_filters(
        &self,
        db: &Surreal<Any>,
        aliases: &HashMap<String, RecordId>,
    ) -> Result<bool, Box<dyn Error + Send + Sync>> {
        for ep in &self.edge_patterns {
            for (filter, alias) in [
                (&ep.v1_filter, ep.v1_alias_info.alias.as_deref()),
                (&ep.v2_filter, ep.v2_alias_info.alias.as_deref()),
            ] {
                let (Some(filter), Some(alias)) = (filter, alias) else {
                    continue;
                };
                let Some(v_id) = aliases.get(alias) else {
                    continue;
                };
                let v_id_sql = v_id.to_sql();
                let query = format!("RETURN {v_id_sql}[WHERE {filter}]");
                crate::metrics::record_query();
                let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                if is_absent_or_null(&result) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Build the `[WHERE ...]` clause for an edge traversal: an optional edge
    /// filter plus, when `has_trigger`, ordering against the trigger edge
    /// bound as `$__e` by `with_ts_let`.
    ///
    /// `id` breaks ties because `time::nano()` only has microsecond
    /// resolution: edges written in the same microsecond would otherwise be
    /// mutually invisible under a strict `<` and the match would be lost.
    fn build_edge_where_clause(edge_filter: &Option<String>, has_trigger: bool) -> String {
        let ts = has_trigger.then_some(
            "($__e.created_at IS NONE OR created_at < $__e.created_at \
             OR (created_at = $__e.created_at AND id < $__e.id))",
        );
        match (edge_filter.as_deref(), ts) {
            (None, None) => String::new(),
            (Some(f), None) => format!("[WHERE {f}]"),
            (None, Some(t)) => format!("[WHERE {t}]"),
            (Some(f), Some(t)) => format!("[WHERE {t} AND {f}]"),
        }
    }

    /// Prefix a traversal query with the optional completing-piece `LET`,
    /// returning the statements to send and the index of the query's result.
    fn with_ts_let(ts_let: Option<&str>, query: String) -> (Vec<String>, usize) {
        match ts_let {
            Some(l) => (vec![l.to_string(), query], 1),
            None => (vec![query], 0),
        }
    }

    /// Run a traversal's statements through the coalescer if supplied, else
    /// directly. Always yields a `Vec` (empty on failure or a non-array result).
    async fn run_traversal(
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        stmts: Vec<String>,
        idx: usize,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        match coalescer {
            Some(c) => match c.query(stmts, idx, Take::Many).await {
                serde_json::Value::Array(a) => Ok(a),
                _ => Ok(Vec::new()),
            },
            None => {
                crate::metrics::record_query();
                Ok(db.query(stmts.join(";\n")).await?.take(idx)?)
            }
        }
    }

    /// Check whether a single new/updated edge completes any pattern, via
    /// targeted queries rather than a full table scan. Returns one output
    /// value per match found.
    pub async fn check_edge(
        &self,
        db: &Surreal<Any>,
        edge_table: &str,
        in_id: &str,
        out_id: &str,
        trigger: TriggerContext,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        self.check_edge_with(db, None, edge_table, in_id, out_id, trigger)
            .await
    }

    /// As [`check_edge`], but batches its traversal queries through a
    /// [`Coalescer`] when one is supplied. Behaviour is identical either way.
    pub async fn check_edge_with(
        &self,
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        edge_table: &str,
        in_id: &str,
        out_id: &str,
        trigger: TriggerContext,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        let mut results = Vec::new();

        for (trigger_idx, ep) in self.edge_patterns.iter().enumerate() {
            // Only consider edge patterns that match the trigger edge's table.
            // For wildcard patterns, any edge table is accepted.
            if !ep.is_wildcard && ep.edge != edge_table {
                continue;
            }

            // Extract before_state and determine if we skip the edge staleness check
            let (skip_edge_staleness, edge_before_state) = match &trigger {
                TriggerContext::EdgeTrigger { before_state } => (false, before_state.clone()),
                TriggerContext::VertexTrigger => (true, None),
            };

            // --- Staleness check for edge updates (skipped for VertexTrigger) ---
            if !skip_edge_staleness {
                if let Some(ref old) = edge_before_state {
                    if ep.edge_filter.is_none() {
                        // No filter: edge already existed with correct endpoints → STALE
                        debug!(
                            "check_edge: edge {edge_table} {in_id}->{out_id} STALE (update, no filter)"
                        );
                        continue;
                    }
                    // Has filter: evaluate old state against filter using SurrealDB
                    let filter = ep.edge_filter.as_ref().unwrap();
                    let old_json = serde_json::to_string(old)?;
                    let query =
                        format!("RETURN array::len(SELECT * FROM [{old_json}] WHERE {filter}) > 0");
                    crate::metrics::record_query();
                    let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                    let old_passed = result.and_then(|v| v.as_bool()).unwrap_or(false);
                    if old_passed {
                        debug!(
                            "check_edge: edge {edge_table} {in_id}->{out_id} STALE (update, old passed filter)"
                        );
                        continue;
                    }
                    debug!(
                        "check_edge: edge {edge_table} {in_id}->{out_id} NEW (update, old did NOT pass filter)"
                    );
                }
            }

            // On a create, bind the trigger edge as $__e so the traversals
            // below can order against it in the same round trip. Runs on
            // every touched edge, so this is one traversal, not one per field.
            let is_create = !skip_edge_staleness && edge_before_state.is_none();
            let ts_let: Option<String> = is_create.then(|| {
                format!("LET $__e = array::first({in_id}->{edge_table}[WHERE out = {out_id}].*)")
            });

            // --- Verify trigger edge passes its own edge filter (if any) ---
            // The staleness check only evaluates the OLD state against the filter.
            // We must also confirm the CURRENT edge satisfies the filter before proceeding.
            if let Some(ref filter) = ep.edge_filter {
                let filter_query = format!(
                    "RETURN array::len({in_id}->{edge_table}[WHERE out = {out_id} AND {filter}]) > 0"
                );
                crate::metrics::record_query();
                let filter_result: Option<serde_json::Value> =
                    db.query(&filter_query).await?.take(0)?;
                let passes = filter_result.and_then(|v| v.as_bool()).unwrap_or(false);
                if !passes {
                    debug!(
                        "check_edge: trigger edge {edge_table} {in_id}->{out_id} does not pass edge filter: {filter}"
                    );
                    continue;
                }
            }

            // Map SurrealDB in/out to pattern v1/v2 based on direction
            let (v1, v2) = match ep.direction {
                Direction::Right => (in_id, out_id),
                Direction::Left => (out_id, in_id),
            };

            let mut aliases = HashMap::new();
            if let Some(a) = &ep.v1_alias_info.alias {
                aliases.insert(a.clone(), v1.to_string());
            }
            if let Some(a) = &ep.v2_alias_info.alias {
                aliases.insert(a.clone(), v2.to_string());
            }

            let remaining: Vec<usize> = (0..self.edge_patterns.len())
                .filter(|&i| i != trigger_idx)
                .collect();

            let matches = self
                .check_remaining_db(db, coalescer, aliases, &remaining, ts_let.as_deref())
                .await?;
            for full_aliases in matches {
                let alias_ids: HashMap<String, RecordId> = full_aliases
                    .iter()
                    .map(|(a, s)| (a.clone(), parse_record_id(s)))
                    .collect();

                // Run the action (RELATE) and fetch the output fields together.
                // When the pattern has no actions this degenerates to the plain
                // output fetch, so both cases cost exactly one round trip.
                results.push(
                    self.apply_action_and_fetch_output(db, coalescer, &alias_ids)
                        .await?,
                );
            }
        }
        Ok(results)
    }

    /// For each edge pattern filtered on this vertex's table (plus any
    /// standalone vertex-only pattern), re-evaluate against connected edges.
    /// Returns one output value per match found.
    pub async fn check_vertex(
        &self,
        db: &Surreal<Any>,
        vertex_id: &str,
        before_state: Option<serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        self.check_vertex_with(db, None, vertex_id, before_state)
            .await
    }

    /// As [`check_vertex`], but batches its traversal queries (and the edges
    /// it re-checks) through a [`Coalescer`] when one is supplied.
    pub async fn check_vertex_with(
        &self,
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        vertex_id: &str,
        before_state: Option<serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error + Send + Sync>> {
        // Parse vertex table from vertex_id (e.g., "person:1" → "person")
        let table = vertex_id
            .split_once(':')
            .map(|(t, _)| t)
            .unwrap_or(vertex_id);

        let mut results = Vec::new();

        // Standalone vertex-only patterns — the vertex itself IS the complete match
        for vp in &self.vertex_patterns {
            if vp.table != table {
                continue;
            }

            // Staleness check: if old state already passed the filter → STALE
            if let Some(ref old) = before_state {
                if let Some(ref filter) = vp.filter {
                    let old_json = serde_json::to_string(old)?;
                    let query =
                        format!("RETURN array::len(SELECT * FROM [{old_json}] WHERE {filter}) > 0");
                    crate::metrics::record_query();
                    let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                    let old_passed = result.and_then(|v| v.as_bool()).unwrap_or(false);
                    if old_passed {
                        debug!(
                            "check_vertex: vertex-only pattern {vertex_id} STALE (old passed filter)"
                        );
                        continue;
                    }
                } else {
                    // No filter and vertex already existed → STALE (update to existing vertex)
                    debug!(
                        "check_vertex: vertex-only pattern {vertex_id} STALE (no filter, update)"
                    );
                    continue;
                }
            }

            // For creates (before_state=None): check filter if present
            if let Some(ref filter) = vp.filter {
                let query = format!("RETURN {vertex_id}[WHERE {filter}]");
                crate::metrics::record_query();
                let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                if is_absent_or_null(&result) {
                    debug!("check_vertex: vertex-only pattern {vertex_id} does not pass filter");
                    continue;
                }
            }

            // Vertex matches — build alias map and fetch output
            let mut aliases = HashMap::new();
            aliases.insert(vp.alias.clone(), parse_record_id(vertex_id));
            results.push(self.fetch_match_output(db, &aliases).await?);
            debug!(
                "check_vertex: vertex-only match for {vertex_id} alias={}",
                vp.alias
            );
        }

        // Find edge patterns that reference this vertex's table with a filter
        for ep in &self.edge_patterns {
            let matches_v1 = ep.v1_filter.is_some() && ep.v1_table == table;
            let matches_v2 = ep.v2_filter.is_some() && ep.v2_table == table;

            if !matches_v1 && !matches_v2 {
                continue;
            }

            // Staleness check: if old state already passed the filter → STALE
            if let Some(ref old) = before_state {
                let filters_to_check: Vec<&str> = [
                    if matches_v1 {
                        ep.v1_filter.as_deref()
                    } else {
                        None
                    },
                    if matches_v2 {
                        ep.v2_filter.as_deref()
                    } else {
                        None
                    },
                ]
                .into_iter()
                .flatten()
                .collect();

                let mut all_stale = true;
                for filter in &filters_to_check {
                    let old_json = serde_json::to_string(old)?;
                    let query =
                        format!("RETURN array::len(SELECT * FROM [{old_json}] WHERE {filter}) > 0");
                    crate::metrics::record_query();
                    let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                    let old_passed = result.and_then(|v| v.as_bool()).unwrap_or(false);
                    if !old_passed {
                        all_stale = false;
                        break;
                    }
                }
                if all_stale {
                    debug!(
                        "check_vertex: vertex {vertex_id} STALE (old state already passed filter)"
                    );
                    continue;
                }
            }

            // Find connected edges via traversals (Rule 4), both directions
            // relative to this vertex.
            let edge = &ep.edge;
            let mut edge_records = Self::run_traversal(
                db,
                coalescer,
                vec![format!("RETURN {vertex_id}->{edge}.*")],
                0,
            )
            .await?;
            edge_records.extend(
                Self::run_traversal(
                    db,
                    coalescer,
                    vec![format!("RETURN {vertex_id}<-{edge}.*")],
                    0,
                )
                .await?,
            );

            // Re-evaluate each connected edge as if it had just been written.
            for edge_rec in &edge_records {
                let Some(in_id) = edge_rec.get("in").and_then(|v| v.as_str()) else {
                    continue;
                };
                let Some(out_id) = edge_rec.get("out").and_then(|v| v.as_str()) else {
                    continue;
                };

                match self
                    .check_edge_with(
                        db,
                        coalescer,
                        edge,
                        in_id,
                        out_id,
                        TriggerContext::VertexTrigger,
                    )
                    .await
                {
                    Ok(matches) => results.extend(matches),
                    Err(e) => {
                        debug!("check_vertex: check_edge failed for {edge} {in_id}->{out_id}: {e}");
                    }
                }
            }
        }

        Ok(results)
    }

    /// Recursively check remaining patterns using targeted DB queries.
    /// Aliases map alias names to SurrealQL record ID strings.
    ///
    /// When `ts_let` is set, every edge traversal orders against the trigger
    /// edge it binds (completing-piece check for creates); `None` queries
    /// current state only (updates and vertex triggers).
    fn check_remaining_db<'a>(
        &'a self,
        db: &'a Surreal<Any>,
        coalescer: Option<&'a Coalescer>,
        aliases: HashMap<String, String>,
        remaining: &'a [usize],
        ts_let: Option<&'a str>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Vec<HashMap<String, String>>, Box<dyn Error + Send + Sync>>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if remaining.is_empty() {
                // --- Vertex filter checks (Rule 3) ---
                // Check all vertex filters against current state before reporting a match.
                let alias_ids: HashMap<String, RecordId> = aliases
                    .iter()
                    .map(|(a, s)| (a.clone(), parse_record_id(s)))
                    .collect();
                if !self.check_vertex_filters(db, &alias_ids).await? {
                    return Ok(vec![]);
                }
                return Ok(vec![aliases]);
            }

            let (pos, &edge_idx) = remaining
                .iter()
                .enumerate()
                .find(|&(_, &idx)| {
                    let ep = &self.edge_patterns[idx];
                    let v1_known = ep
                        .v1_alias_info
                        .alias
                        .as_deref()
                        .is_some_and(|a| aliases.contains_key(a));
                    let v2_known = ep
                        .v2_alias_info
                        .alias
                        .as_deref()
                        .is_some_and(|a| aliases.contains_key(a));
                    v1_known || v2_known
                })
                .expect("Disconnected pattern");

            let mut rest = remaining.to_vec();
            rest.remove(pos);

            let ep = &self.edge_patterns[edge_idx];
            let v1_alias = ep.v1_alias_info.alias.as_deref();
            let v2_alias = ep.v2_alias_info.alias.as_deref();
            let v1_val = v1_alias.and_then(|a| aliases.get(a));
            let v2_val = v2_alias.and_then(|a| aliases.get(a));

            let where_clause = Self::build_edge_where_clause(&ep.edge_filter, ts_let.is_some());

            // Map v1/v2 to SurrealDB in/out: Right → v1=in,v2=out; Left → v2=in,v1=out
            // In SurrealDB: RELATE A->edge->B stores in=A, out=B
            let (in_val, out_val) = match ep.direction {
                Direction::Right => (v1_val, v2_val),
                Direction::Left => (v2_val, v1_val),
            };
            let (in_table, out_table) = match ep.direction {
                Direction::Right => (&ep.v1_table, &ep.v2_table),
                Direction::Left => (&ep.v2_table, &ep.v1_table),
            };

            match (in_val, out_val) {
                (Some(in_id), Some(out_id)) => {
                    // Both known: graph traversal existence check (Rule 1).
                    // Hot path: one of these per touched edge.
                    let query = format!(
                        "RETURN {out_id} IN {in_id}->{edge}{where_clause}->{out_table}",
                        edge = ep.edge,
                    );
                    let (stmts, idx) = Self::with_ts_let(ts_let, query);
                    let result = Self::run_traversal(db, coalescer, stmts, idx).await?;
                    if !result
                        .into_iter()
                        .next()
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
                    {
                        return Ok(vec![]);
                    }
                    self.check_remaining_db(db, coalescer, aliases, &rest, ts_let)
                        .await
                }
                (Some(in_id), None) => {
                    // in known, out unknown: traverse forward (Rule 2)
                    let query = format!(
                        "RETURN {in_id}->{edge}{where_clause}->{out_table}",
                        edge = ep.edge,
                    );
                    let (stmts, idx) = Self::with_ts_let(ts_let, query);
                    let nodes = Self::run_traversal(db, coalescer, stmts, idx).await?;
                    let unknown_alias = match ep.direction {
                        Direction::Right => v2_alias,
                        Direction::Left => v1_alias,
                    };
                    let mut all = Vec::new();
                    for val in &nodes {
                        let Some(id_str) = val.as_str() else { continue };
                        if unknown_alias
                            .is_some_and(|a| aliases.get(a).is_some_and(|k| k != id_str))
                        {
                            continue;
                        }
                        let mut ext = aliases.clone();
                        if let Some(a) = unknown_alias {
                            ext.entry(a.to_string())
                                .or_insert_with(|| id_str.to_string());
                        }
                        all.extend(self.check_remaining_db(db, coalescer, ext, &rest, ts_let).await?);
                    }
                    Ok(all)
                }
                (None, Some(out_id)) => {
                    // out known, in unknown: traverse backward (Rule 2)
                    let query = format!(
                        "RETURN {out_id}<-{edge}{where_clause}<-{in_table}",
                        edge = ep.edge,
                    );
                    let (stmts, idx) = Self::with_ts_let(ts_let, query);
                    let nodes = Self::run_traversal(db, coalescer, stmts, idx).await?;
                    let unknown_alias = match ep.direction {
                        Direction::Right => v1_alias,
                        Direction::Left => v2_alias,
                    };
                    let mut all = Vec::new();
                    for val in &nodes {
                        let Some(id_str) = val.as_str() else { continue };
                        if unknown_alias
                            .is_some_and(|a| aliases.get(a).is_some_and(|k| k != id_str))
                        {
                            continue;
                        }
                        let mut ext = aliases.clone();
                        if let Some(a) = unknown_alias {
                            ext.entry(a.to_string())
                                .or_insert_with(|| id_str.to_string());
                        }
                        all.extend(self.check_remaining_db(db, coalescer, ext, &rest, ts_let).await?);
                    }
                    Ok(all)
                }
                _ => Ok(vec![]),
            }
        })
    }
}
