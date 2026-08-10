use super::compiler::PatternCompiler;
use super::matching::types::Direction;
use std::collections::HashMap;
use std::error::Error;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::{RecordId, SurrealValue};

impl PatternCompiler {
    /// `before`, when set, restricts the join to edges that already existed at
    /// that watermark — so the resulting matches are exactly the ones that
    /// predate the current run.
    pub(crate) async fn collect_edge_rows(
        &self,
        db: &Surreal<Any>,
        before: Option<i64>,
    ) -> Result<Vec<Vec<(RecordId, RecordId)>>, Box<dyn Error + Send + Sync>> {
        #[derive(SurrealValue)]
        struct EdgeRow {
            #[surreal(rename = "in")]
            src: RecordId,
            out: RecordId,
        }

        // One edge pattern's table is independent of another's, so query them
        // concurrently; join_all preserves order, matching edge_patterns'.
        let where_clause = Self::where_clause(Self::watermark_predicate(before).as_deref());
        let per_pattern = futures::future::join_all(self.edge_patterns.iter().map(|ep| {
            let where_clause = &where_clause;
            async move {
                crate::metrics::record_query();
                // `edge_alternatives` holds `[edge]` for a single-type pattern
                // and every listed alternative for a multi-type one; a
                // wildcard pattern has none, so fall back to `ep.edge` (its
                // "?" — already unsupported here, unchanged from before).
                let targets = if ep.edge_alternatives.is_empty() {
                    ep.edge.clone()
                } else {
                    ep.edge_alternatives.join(", ")
                };
                let rows: Vec<EdgeRow> = db
                    .query(format!("SELECT in, out FROM {targets}{where_clause}"))
                    .await?
                    .take(0)?;
                Ok::<_, Box<dyn Error + Send + Sync>>(
                    rows.into_iter()
                        .map(|r| match ep.direction {
                            Direction::Right => (r.src, r.out),
                            Direction::Left => (r.out, r.src),
                        })
                        .collect::<Vec<_>>(),
                )
            }
        }))
        .await;
        per_pattern.into_iter().collect()
    }

    /// Build HashMap indexes keyed by v1 for O(1) join lookups.
    #[allow(clippy::mutable_key_type)]
    fn build_edge_indexes(
        edge_rows: &[Vec<(RecordId, RecordId)>],
    ) -> Vec<HashMap<RecordId, Vec<RecordId>>> {
        edge_rows
            .iter()
            .map(|rows| {
                let mut idx: HashMap<RecordId, Vec<RecordId>> = HashMap::new();
                for (v1, v2) in rows {
                    idx.entry(v1.clone()).or_default().push(v2.clone());
                }
                idx
            })
            .collect()
    }

    /// Find all complete pattern matches starting from edge_rows[0].
    pub(crate) fn find_all_matches(
        &self,
        edge_rows: &[Vec<(RecordId, RecordId)>],
    ) -> Vec<HashMap<String, RecordId>> {
        if edge_rows.is_empty() || edge_rows[0].is_empty() {
            return vec![];
        }
        let v1_indexes = Self::build_edge_indexes(edge_rows);
        let ep = &self.edge_patterns[0];
        edge_rows[0]
            .iter()
            .filter_map(|(v1, v2)| {
                let mut aliases = HashMap::new();
                if let Some(a) = &ep.v1_alias_info.alias {
                    aliases.insert(a.clone(), v1.clone());
                }
                if let Some(a) = &ep.v2_alias_info.alias {
                    aliases.insert(a.clone(), v2.clone());
                }
                self.find_match(edge_rows, &v1_indexes, &aliases, 1)
            })
            .collect()
    }

    /// Returns the completed alias map if a full match is found, or None.
    fn find_match(
        &self,
        edge_rows: &[Vec<(RecordId, RecordId)>],
        v1_indexes: &[HashMap<RecordId, Vec<RecordId>>],
        aliases: &HashMap<String, RecordId>,
        from: usize,
    ) -> Option<HashMap<String, RecordId>> {
        if from >= self.edge_patterns.len() {
            return Some(aliases.clone());
        }
        let ep = &self.edge_patterns[from];
        let v1_alias = ep.v1_alias_info.alias.as_deref();
        let v2_alias = ep.v2_alias_info.alias.as_deref();

        if let Some(known_v1) = v1_alias.and_then(|a| aliases.get(a)) {
            if let Some(v2s) = v1_indexes[from].get(known_v1) {
                for v2 in v2s {
                    let v2_ok = v2_alias
                        .map(|a| aliases.get(a).is_none_or(|k| k == v2))
                        .unwrap_or(true);
                    if v2_ok {
                        let mut ext = aliases.clone();
                        if let Some(a) = v2_alias {
                            ext.entry(a.to_string()).or_insert_with(|| v2.clone());
                        }
                        if let Some(r) = self.find_match(edge_rows, v1_indexes, &ext, from + 1) {
                            return Some(r);
                        }
                    }
                }
            }
            return None;
        }

        for (v1, v2) in &edge_rows[from] {
            let v1_ok = v1_alias
                .map(|a| aliases.get(a).is_none_or(|k| k == v1))
                .unwrap_or(true);
            let v2_ok = v2_alias
                .map(|a| aliases.get(a).is_none_or(|k| k == v2))
                .unwrap_or(true);
            if v1_ok && v2_ok {
                let mut ext = aliases.clone();
                if let Some(a) = v1_alias {
                    ext.entry(a.to_string()).or_insert_with(|| v1.clone());
                }
                if let Some(a) = v2_alias {
                    ext.entry(a.to_string()).or_insert_with(|| v2.clone());
                }
                if let Some(r) = self.find_match(edge_rows, v1_indexes, &ext, from + 1) {
                    return Some(r);
                }
            }
        }
        None
    }
}
