use super::compiler::{PatternCompiler, TriggerContext};
use crate::coalesce::{Coalescer, Take};
use super::matching::types::Direction;
use crate::utils::{is_absent_or_null, parse_record_id, row_id_string};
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
        coalescer: Option<&Coalescer>,
        aliases: &HashMap<String, RecordId>,
    ) -> Result<bool, Box<dyn Error + Send + Sync>> {
        // Gather every filtered endpoint's query up front. Each is kept as its
        // own `RETURN <id>[WHERE ...]` statement (not folded into one combined
        // expression: a failing `[WHERE ...]` filter yields SurrealDB's NONE,
        // which a `[a, b, ...]` array literal silently drops rather than
        // keeping as a positional null — probed against SurrealDB 3.0.5 and
        // confirmed unusable for this). Instead, when a coalescer is present,
        // issue them concurrently so the coalescer's own batching (see
        // `coalesce.rs`) lands them in one round trip.
        let mut queries = Vec::new();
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
                queries.push(format!("RETURN {}[WHERE {filter}]", v_id.to_sql()));
            }
        }
        if queries.is_empty() {
            return Ok(true);
        }

        match coalescer {
            Some(c) => {
                let futs = queries
                    .into_iter()
                    .map(|query| c.query(vec![query], 0, Take::Single));
                let results = futures::future::join_all(futs).await;
                Ok(results.iter().all(|v| !v.is_null()))
            }
            None => {
                for query in queries {
                    crate::metrics::record_query();
                    let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                    if is_absent_or_null(&result) {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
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

    /// Run a single `RETURN <bool expr>` statement through the coalescer if
    /// supplied, else directly, and interpret the result as a bool (false on
    /// absence/failure — mirrors the old `Option<Value>` -> `as_bool()` ->
    /// `unwrap_or(false)` chain every call site used to repeat).
    async fn eval_bool_query(
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        query: String,
    ) -> Result<bool, Box<dyn Error + Send + Sync>> {
        let value: serde_json::Value = match coalescer {
            Some(c) => c.query(vec![query], 0, Take::Single).await,
            None => {
                crate::metrics::record_query();
                let result: Option<serde_json::Value> = db.query(&query).await?.take(0)?;
                result.unwrap_or(serde_json::Value::Null)
            }
        };
        Ok(value.as_bool().unwrap_or(false))
    }

    /// Whether `old` (a captured before-state) already satisfied `filter` —
    /// the "was this already matching before this write?" staleness check,
    /// shared by the edge-update, vertex-only, and vertex-filtered-edge paths.
    async fn old_passes_filter(
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        old: &serde_json::Value,
        filter: &str,
    ) -> Result<bool, Box<dyn Error + Send + Sync>> {
        let old_json = serde_json::to_string(old)?;
        let query = format!("RETURN array::len(SELECT * FROM [{old_json}] WHERE {filter}) > 0");
        Self::eval_bool_query(db, coalescer, query).await
    }

    /// Whether an update to an existing row is stale: with no filter, any
    /// update to a row that already existed is stale; with a filter, stale
    /// iff the old state already passed it.
    async fn is_stale_update(
        db: &Surreal<Any>,
        coalescer: Option<&Coalescer>,
        old: &serde_json::Value,
        filter: Option<&str>,
    ) -> Result<bool, Box<dyn Error + Send + Sync>> {
        match filter {
            None => Ok(true),
            Some(f) => Self::old_passes_filter(db, coalescer, old, f).await,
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
            // Only consider edge patterns that match the trigger edge's table
            // (any of its listed alternatives). Wildcard patterns accept any
            // edge table.
            if !ep.accepts_edge_table(edge_table) {
                continue;
            }

            // --- Staleness check for edge updates (skipped for VertexTrigger) ---
            if let TriggerContext::EdgeTrigger {
                before_state: Some(old),
            } = &trigger
            {
                if Self::is_stale_update(db, coalescer, old, ep.edge_filter.as_deref()).await? {
                    debug!("check_edge: edge {edge_table} {in_id}->{out_id} STALE (update)");
                    continue;
                }
                debug!("check_edge: edge {edge_table} {in_id}->{out_id} NEW (update)");
            }

            // On a create, bind the trigger edge as $__e so the traversals
            // below can order against it in the same round trip. Runs on
            // every touched edge, so this is one traversal, not one per field.
            let is_create = matches!(
                &trigger,
                TriggerContext::EdgeTrigger { before_state: None }
            );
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
                let passes = Self::eval_bool_query(db, coalescer, filter_query).await?;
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
                // `None` means this exact match was already reported before.
                if let Some(output) = self
                    .apply_action_and_fetch_output_if_new(db, coalescer, &alias_ids)
                    .await?
                {
                    results.push(output);
                }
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
            if let Some(ref old) = before_state
                && Self::is_stale_update(db, coalescer, old, vp.filter.as_deref()).await?
            {
                debug!("check_vertex: vertex-only pattern {vertex_id} STALE (update)");
                continue;
            }

            // For creates (before_state=None): check filter if present
            if let Some(ref filter) = vp.filter {
                let query = format!("RETURN array::len({vertex_id}[WHERE {filter}]) > 0");
                if !Self::eval_bool_query(db, coalescer, query).await? {
                    debug!("check_vertex: vertex-only pattern {vertex_id} does not pass filter");
                    continue;
                }
            }

            // Vertex matches — build alias map and fetch output
            let mut aliases = HashMap::new();
            aliases.insert(vp.alias.clone(), parse_record_id(vertex_id));
            if let Some(output) = self.apply_action_and_fetch_output_if_new(db, coalescer, &aliases).await? {
                results.push(output);
            }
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
                    if !Self::old_passes_filter(db, coalescer, old, filter).await? {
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
            // relative to this vertex, across every alternative edge type.
            let edge = ep.edge_hop();
            let edge_records = Self::run_traversal(
                db,
                coalescer,
                vec![format!(
                    "RETURN array::concat({vertex_id}->{edge}.*, {vertex_id}<-{edge}.*)"
                )],
                0,
            )
            .await?;

            // Re-evaluate each connected edge as if it had just been written.
            // Concurrent, not sequential: each is an independent round trip
            // group, and running them one at a time also starves the
            // coalescer of anything to batch them with.
            //
            // The edge's own table (not the pattern's `edge_hop()`, which may
            // be a multi-type "(a, b)" traversal spec) is read back from each
            // record's own id, so a re-check on a non-primary alternative
            // still passes the correct literal table to `check_edge_with`.
            // Collected as owned strings first so they outlive the futures
            // built from them below (each future borrows its own table/id).
            let touched: Vec<(String, String, String)> = edge_records
                .iter()
                .filter_map(|edge_rec| {
                    let table = row_id_string(edge_rec)?
                        .split_once(':')
                        .map(|(t, _)| t.to_string())?;
                    let in_id = edge_rec.get("in").and_then(|v| v.as_str())?.to_string();
                    let out_id = edge_rec.get("out").and_then(|v| v.as_str())?.to_string();
                    Some((table, in_id, out_id))
                })
                .collect();
            let checks = touched.iter().map(|(table, in_id, out_id)| {
                self.check_edge_with(db, coalescer, table, in_id, out_id, TriggerContext::VertexTrigger)
            });
            for outcome in futures::future::join_all(checks).await {
                match outcome {
                    Ok(matches) => results.extend(matches),
                    Err(e) => debug!("check_vertex: check_edge failed for {edge}: {e}"),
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
                if !self.check_vertex_filters(db, coalescer, &alias_ids).await? {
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
                        edge = ep.edge_hop(),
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
                (Some(_), None) | (None, Some(_)) => {
                    // Exactly one endpoint known: traverse toward the unknown
                    // one (Rule 2), forward or backward depending on which.
                    let (query, unknown_alias) = match (in_val, out_val) {
                        (Some(in_id), None) => (
                            format!(
                                "RETURN {in_id}->{edge}{where_clause}->{out_table}",
                                edge = ep.edge_hop(),
                            ),
                            match ep.direction {
                                Direction::Right => v2_alias,
                                Direction::Left => v1_alias,
                            },
                        ),
                        (None, Some(out_id)) => (
                            format!(
                                "RETURN {out_id}<-{edge}{where_clause}<-{in_table}",
                                edge = ep.edge_hop(),
                            ),
                            match ep.direction {
                                Direction::Right => v1_alias,
                                Direction::Left => v2_alias,
                            },
                        ),
                        _ => unreachable!("outer match guarantees exactly one side is known"),
                    };
                    let (stmts, idx) = Self::with_ts_let(ts_let, query);
                    let nodes = Self::run_traversal(db, coalescer, stmts, idx).await?;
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
