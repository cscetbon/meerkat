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

        let where_clause = match before {
            Some(w) => format!(" WHERE created_at < {w}"),
            None => String::new(),
        };
        let mut edge_rows = Vec::new();
        for ep in &self.edge_patterns {
            crate::metrics::record_query();
            let rows: Vec<EdgeRow> = db
                .query(format!("SELECT in, out FROM {}{where_clause}", ep.edge))
                .await?
                .take(0)?;
            edge_rows.push(
                rows.into_iter()
                    .map(|r| match ep.direction {
                        Direction::Right => (r.src, r.out),
                        Direction::Left => (r.out, r.src),
                    })
                    .collect(),
            );
        }
        Ok(edge_rows)
    }

    pub(crate) async fn fetch_match_output(
        &self,
        db: &Surreal<Any>,
        alias_values: &HashMap<String, RecordId>,
    ) -> Result<serde_json::Value, Box<dyn Error + Send + Sync>> {
        let alias_map: HashMap<_, _> = alias_values
            .keys()
            .map(|a| (a.clone(), format!("$alias_{a}")))
            .collect();

        let (content_lets, content) = self.compile_content(&alias_map);
        let return_obj = if content.is_empty() {
            format!(
                "{{ {} }}",
                alias_map
                    .iter()
                    .map(|(a, v)| format!("{a}: {v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        } else {
            content
                .strip_prefix(" CONTENT ")
                .unwrap_or("{}")
                .to_string()
        };

        let mut stmts = content_lets;
        stmts.push(format!("RETURN {return_obj}"));
        let return_idx = stmts.len() - 1;

        crate::metrics::record_query();
        let mut query = db.query(stmts.join(";\n"));
        for (alias, id) in alias_values {
            query = query.bind((format!("alias_{alias}"), id.clone()));
        }
        let row: Option<serde_json::Value> = query.await?.take(return_idx)?;
        Ok(row.unwrap_or(serde_json::Value::Null))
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
