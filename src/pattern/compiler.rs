use super::action::ActionPattern;
use super::matching::pattern_matcher::PatternMatcher;
use super::matching::types::{Direction, EdgePattern, Pattern};
use super::output::OutputMapping;
use super::parser;
use crate::utils::{get_relations, parse_record_id};
use std::collections::HashMap;
use std::error::Error;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::{RecordId, SurrealValue};
use tracing::debug;

pub struct PatternCompiler {
    edge_patterns: Vec<EdgePattern>,
    actions: Vec<ActionPattern>,
    outputs: Vec<OutputMapping>,
}

impl PatternCompiler {
    pub fn new(input: &str) -> Result<Self, Box<dyn Error>> {
        let (pattern_strs, action_strs, output_strs) = parser::parse(input)?;
        let mut relations = Vec::new();
        for s in &pattern_strs {
            relations.extend(get_relations(s.clone())?);
        }
        let patterns = PatternMatcher::parse_patterns(&relations)?;
        let actions = PatternMatcher::parse_actions(&action_strs)?;
        let outputs = PatternMatcher::parse_outputs(&output_strs)?;
        let edge_patterns = patterns.into_iter()
            .map(|Pattern::Edge(ep)| ep)
            .collect();
        Ok(Self { edge_patterns, actions, outputs })
    }

    pub fn compile(&self) -> Vec<String> {
        if self.actions.is_empty() { return vec![]; }
        // CHANGEFEED on input edge tables (to detect new edges for matching)
        self.input_edge_tables().iter()
            .map(|table| format!("DEFINE TABLE {table} CHANGEFEED 15m"))
            .collect()
    }

    /// Returns the unique input edge table names from the pattern.
    pub fn input_edge_tables(&self) -> Vec<String> {
        let mut tables: Vec<String> = self.edge_patterns.iter().map(|ep| ep.edge.clone()).collect();
        tables.sort();
        tables.dedup();
        tables
    }

    pub async fn execute(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        for stmt in self.compile() {
            debug!("Executing: {stmt}");
            db.query(stmt.as_str()).await?;
        }
        Ok(())
    }

    pub async fn catch_up(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        if self.actions.is_empty() { return Ok(()); }
        let edge_rows = self.collect_edge_rows(db).await?;
        let action_query = self.compile_action_query();
        for aliases in self.find_all_matches(&edge_rows) {
            let mut query = db.query(&action_query);
            for (alias, id) in &aliases {
                query = query.bind((format!("alias_{alias}"), id.clone()));
            }
            query.await?;
        }
        Ok(())
    }

    pub async fn query_results(&self, db: &Surreal<Any>) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
        if !self.actions.is_empty() {
            let select = self.output_select_clause();
            let mut all = Vec::new();
            for action in &self.actions {
                let rows: Vec<serde_json::Value> = db.query(format!("SELECT {select} FROM {}", action.edge))
                    .await?.take(0).unwrap_or_default();
                all.extend(rows);
            }
            return Ok(all);
        }

        let edge_rows = self.collect_edge_rows(db).await?;
        let mut results = Vec::new();
        for aliases in self.find_all_matches(&edge_rows) {
            results.push(self.fetch_match_output(db, &aliases).await?);
        }
        Ok(results)
    }

    async fn collect_edge_rows(&self, db: &Surreal<Any>) -> Result<Vec<Vec<(RecordId, RecordId)>>, Box<dyn Error>> {
        #[derive(SurrealValue)]
        struct EdgeRow {
            #[surreal(rename = "in")]
            src: RecordId,
            out: RecordId,
        }

        let mut edge_rows = Vec::new();
        for ep in &self.edge_patterns {
            let rows: Vec<EdgeRow> = db.query(format!("SELECT in, out FROM {}", ep.edge)).await?.take(0)?;
            edge_rows.push(rows.into_iter().map(|r| match ep.direction {
                Direction::Right => (r.src, r.out),
                Direction::Left => (r.out, r.src),
            }).collect());
        }
        Ok(edge_rows)
    }

    async fn fetch_match_output(
        &self,
        db: &Surreal<Any>,
        alias_values: &HashMap<String, RecordId>,
    ) -> Result<serde_json::Value, Box<dyn Error>> {
        let alias_map: HashMap<_, _> = alias_values.keys()
            .map(|a| (a.clone(), format!("$alias_{a}")))
            .collect();

        let (content_lets, content) = self.compile_content(&alias_map);
        let return_obj = if content.is_empty() {
            format!("{{ {} }}", alias_map.iter().map(|(a, v)| format!("{a}: {v}")).collect::<Vec<_>>().join(", "))
        } else {
            content.strip_prefix(" CONTENT ").unwrap_or("{}").to_string()
        };

        let mut stmts = content_lets;
        stmts.push(format!("RETURN {return_obj}"));
        let return_idx = stmts.len() - 1;

        let mut query = db.query(stmts.join(";\n"));
        for (alias, id) in alias_values {
            query = query.bind((format!("alias_{alias}"), id.clone()));
        }
        let row: Option<serde_json::Value> = query.await?.take(return_idx)?;
        Ok(row.unwrap_or(serde_json::Value::Null))
    }

    /// Build HashMap indexes keyed by v1 for O(1) join lookups.
    #[allow(clippy::mutable_key_type)]
    fn build_edge_indexes(edge_rows: &[Vec<(RecordId, RecordId)>]) -> Vec<HashMap<RecordId, Vec<RecordId>>> {
        edge_rows.iter().map(|rows| {
            let mut idx: HashMap<RecordId, Vec<RecordId>> = HashMap::new();
            for (v1, v2) in rows {
                idx.entry(v1.clone()).or_default().push(v2.clone());
            }
            idx
        }).collect()
    }

    /// Find all complete pattern matches starting from edge_rows[0].
    fn find_all_matches(&self, edge_rows: &[Vec<(RecordId, RecordId)>]) -> Vec<HashMap<String, RecordId>> {
        if edge_rows.is_empty() || edge_rows[0].is_empty() { return vec![]; }
        let v1_indexes = Self::build_edge_indexes(edge_rows);
        let ep = &self.edge_patterns[0];
        edge_rows[0].iter().filter_map(|(v1, v2)| {
            let mut aliases = HashMap::new();
            if let Some(a) = &ep.v1_alias_info.alias { aliases.insert(a.clone(), v1.clone()); }
            if let Some(a) = &ep.v2_alias_info.alias { aliases.insert(a.clone(), v2.clone()); }
            self.find_match(edge_rows, &v1_indexes, &aliases, 1)
        }).collect()
    }

    /// Returns the completed alias map if a full match is found, or None.
    fn find_match(
        &self,
        edge_rows: &[Vec<(RecordId, RecordId)>],
        v1_indexes: &[HashMap<RecordId, Vec<RecordId>>],
        aliases: &HashMap<String, RecordId>,
        from: usize,
    ) -> Option<HashMap<String, RecordId>> {
        if from >= self.edge_patterns.len() { return Some(aliases.clone()); }
        let ep = &self.edge_patterns[from];
        let v1_alias = ep.v1_alias_info.alias.as_deref();
        let v2_alias = ep.v2_alias_info.alias.as_deref();

        if let Some(known_v1) = v1_alias.and_then(|a| aliases.get(a)) {
            if let Some(v2s) = v1_indexes[from].get(known_v1) {
                for v2 in v2s {
                    let v2_ok = v2_alias.map(|a| aliases.get(a).is_none_or(|k| k == v2)).unwrap_or(true);
                    if v2_ok {
                        let mut ext = aliases.clone();
                        if let Some(a) = v2_alias { ext.entry(a.to_string()).or_insert_with(|| v2.clone()); }
                        if let Some(r) = self.find_match(edge_rows, v1_indexes, &ext, from + 1) {
                            return Some(r);
                        }
                    }
                }
            }
            return None;
        }

        for (v1, v2) in &edge_rows[from] {
            let v1_ok = v1_alias.map(|a| aliases.get(a).is_none_or(|k| k == v1)).unwrap_or(true);
            let v2_ok = v2_alias.map(|a| aliases.get(a).is_none_or(|k| k == v2)).unwrap_or(true);
            if v1_ok && v2_ok {
                let mut ext = aliases.clone();
                if let Some(a) = v1_alias { ext.entry(a.to_string()).or_insert_with(|| v1.clone()); }
                if let Some(a) = v2_alias { ext.entry(a.to_string()).or_insert_with(|| v2.clone()); }
                if let Some(r) = self.find_match(edge_rows, v1_indexes, &ext, from + 1) {
                    return Some(r);
                }
            }
        }
        None
    }

    /// Per-edge matching: check if a single new edge completes any pattern.
    /// Uses targeted DB queries instead of full table scans.
    /// `in_id`/`out_id` are SurrealQL record ID strings (e.g. "person:1") from CHANGEFEED.
    /// Returns output values for each match found, ready for display.
    pub async fn check_edge(
        &self,
        db: &Surreal<Any>,
        edge_table: &str,
        in_id: &str,
        out_id: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
        if self.actions.is_empty() { return Ok(vec![]); }
        let action_query = self.compile_action_query();
        let mut results = Vec::new();

        for (trigger_idx, ep) in self.edge_patterns.iter().enumerate() {
            if ep.edge != edge_table { continue; }

            // Map SurrealDB in/out to pattern v1/v2 based on direction
            let (v1, v2) = match ep.direction {
                Direction::Right => (in_id, out_id),
                Direction::Left => (out_id, in_id),
            };

            let mut aliases = HashMap::new();
            if let Some(a) = &ep.v1_alias_info.alias { aliases.insert(a.clone(), v1.to_string()); }
            if let Some(a) = &ep.v2_alias_info.alias { aliases.insert(a.clone(), v2.to_string()); }

            let remaining: Vec<usize> = (0..self.edge_patterns.len())
                .filter(|&i| i != trigger_idx)
                .collect();

            let matches = self.check_remaining_db(db, aliases, &remaining).await?;
            for full_aliases in matches {
                let alias_ids: HashMap<String, RecordId> = full_aliases.iter()
                    .map(|(a, s)| (a.clone(), parse_record_id(s)))
                    .collect();

                // Execute the action (RELATE)
                let mut query = db.query(&action_query);
                for (alias, id) in &alias_ids {
                    query = query.bind((format!("alias_{alias}"), id.clone()));
                }
                query.await?;

                // Fetch the output fields for display
                results.push(self.fetch_match_output(db, &alias_ids).await?);
            }
        }
        Ok(results)
    }

    /// Recursively check remaining patterns using targeted DB queries.
    /// Aliases map alias names to SurrealQL record ID strings.
    fn check_remaining_db<'a>(
        &'a self,
        db: &'a Surreal<Any>,
        aliases: HashMap<String, String>,
        remaining: &'a [usize],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<HashMap<String, String>>, Box<dyn Error>>> + Send + 'a>> {
        Box::pin(async move {
            if remaining.is_empty() { return Ok(vec![aliases]); }

            let (pos, &edge_idx) = remaining.iter().enumerate()
                .find(|&(_, &idx)| {
                    let ep = &self.edge_patterns[idx];
                    let v1_known = ep.v1_alias_info.alias.as_deref().is_some_and(|a| aliases.contains_key(a));
                    let v2_known = ep.v2_alias_info.alias.as_deref().is_some_and(|a| aliases.contains_key(a));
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
                    // Both known: graph traversal existence check
                    // in_id->edge->out_table returns the out nodes; check if out_id is in that set
                    let query = format!("RETURN {} IN {}->{}->{}", out_id, in_id, ep.edge, out_table);
                    let result: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                    if !result.into_iter().next().and_then(|v| v.as_bool()).unwrap_or(false) { return Ok(vec![]); }
                    self.check_remaining_db(db, aliases, &rest).await
                }
                (Some(in_id), None) => {
                    // in known, out unknown: traverse forward to find out nodes
                    let query = format!("RETURN {}->{}->{}", in_id, ep.edge, out_table);
                    let nodes: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                    let unknown_alias = match ep.direction {
                        Direction::Right => v2_alias,
                        Direction::Left => v1_alias,
                    };
                    let mut all = Vec::new();
                    for val in &nodes {
                        let Some(id_str) = val.as_str() else { continue };
                        if unknown_alias.is_some_and(|a| aliases.get(a).is_some_and(|k| k != id_str)) { continue; }
                        let mut ext = aliases.clone();
                        if let Some(a) = unknown_alias { ext.entry(a.to_string()).or_insert_with(|| id_str.to_string()); }
                        all.extend(self.check_remaining_db(db, ext, &rest).await?);
                    }
                    Ok(all)
                }
                (None, Some(out_id)) => {
                    // out known, in unknown: traverse backward to find in nodes
                    let query = format!("RETURN {}<-{}<-{}", out_id, ep.edge, in_table);
                    let nodes: Vec<serde_json::Value> = db.query(&query).await?.take(0)?;
                    let unknown_alias = match ep.direction {
                        Direction::Right => v1_alias,
                        Direction::Left => v2_alias,
                    };
                    let mut all = Vec::new();
                    for val in &nodes {
                        let Some(id_str) = val.as_str() else { continue };
                        if unknown_alias.is_some_and(|a| aliases.get(a).is_some_and(|k| k != id_str)) { continue; }
                        let mut ext = aliases.clone();
                        if let Some(a) = unknown_alias { ext.entry(a.to_string()).or_insert_with(|| id_str.to_string()); }
                        all.extend(self.check_remaining_db(db, ext, &rest).await?);
                    }
                    Ok(all)
                }
                _ => Ok(vec![]),
            }
        })
    }

    fn compile_action_query(&self) -> String {
        let alias_map: HashMap<_, _> = self.edge_patterns.iter()
            .flat_map(|ep| [&ep.v1_alias_info.alias, &ep.v2_alias_info.alias])
            .flatten()
            .map(|a| (a.clone(), format!("$alias_{a}")))
            .collect();
        self.compile_action(&alias_map)
    }

    pub fn action_tables(&self) -> Vec<String> {
        self.actions.iter().map(|a| a.edge.clone()).collect()
    }

    fn output_select_clause(&self) -> String {
        let exprs = self.output_select_expr();
        if exprs.is_empty() { "*".to_string() } else { exprs.join(", ") }
    }

    pub fn output_select_expr(&self) -> Vec<String> {
        self.outputs.iter().flat_map(|o| {
            o.fields.iter().map(|(field, rename)| {
                if field == "id" { format!("<string>{rename} as {rename}") } else { rename.clone() }
            })
        }).collect()
    }

    fn compile_content(&self, alias_map: &HashMap<String, String>) -> (Vec<String>, String) {
        if self.outputs.is_empty() { return (vec![], String::new()); }

        let mut let_lines = Vec::new();
        let mut content_fields = Vec::new();

        for output in &self.outputs {
            let alias_var = alias_map
                .get(&output.alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in output", output.alias));

            let fetch_fields: Vec<&str> = output.fields.iter()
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

        (let_lines, format!(" CONTENT {{ {} }}", content_fields.join(", ")))
    }

    fn compile_action(&self, alias_map: &HashMap<String, String>) -> String {
        let (content_lets, content) = self.compile_content(alias_map);
        let mut lines = content_lets;
        for action in &self.actions {
            let from_val = alias_map
                .get(&action.from_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.from_alias));
            let to_val = alias_map
                .get(&action.to_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.to_alias));
            lines.push(format!(
                "RELATE {from_val}->{edge}:[{from_val}, {to_val}]->{to_val}{content}",
                edge = action.edge,
            ));
        }
        lines.join(";\n        ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compile_two_edge_pattern() {
        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .expect("Should parse");

        let statements = compiler.compile();

        // CHANGEFEED on input edge tables only
        assert!(statements.iter().any(|s| s.contains("DEFINE TABLE acted_in CHANGEFEED")));
        assert!(statements.iter().any(|s| s.contains("DEFINE TABLE directed CHANGEFEED")));
        // No CHANGEFEED on output table (results are returned directly, not polled)
        assert!(!statements.iter().any(|s| s.contains("acted_and_directed")));
        assert!(!statements.iter().any(|s| s.contains("DEFINE INDEX")));

        println!("Generated statements:");
        for s in &statements {
            println!("---\n{}\n", s);
        }
    }

    async fn count_results(db: &Surreal<Any>, table: &str) -> usize {
        let Ok(mut result) = db
            .query(format!("SELECT count() as c FROM {table} GROUP ALL"))
            .await else { return 0 };
        let row: Option<serde_json::Value> = result.take(0).unwrap_or(None);
        row.and_then(|v| v["c"].as_u64()).unwrap_or(0) as usize
    }

    #[tokio::test]
    async fn test_output_fields_stored_on_match() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        compiler.catch_up(&db).await.unwrap();

        let exprs = compiler.output_select_expr();
        assert_eq!(
            exprs,
            vec!["<string>movieId as movieId", "movie", "<string>personId as personId", "actor"]
        );

        assert_eq!(count_results(&db, "acted_and_directed").await, 1);

        let mut result = db.query("SELECT movie, actor FROM acted_and_directed").await.unwrap();
        let rows: Vec<serde_json::Value> = result.take(0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["movie"], "Unforgiven");
        assert_eq!(rows[0]["actor"], "Clint Eastwood");
    }

    #[tokio::test]
    async fn test_end_to_end_pattern_matching() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();

        // Partial pattern — no match yet
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        // Complete pattern — match found
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1);
    }

    #[tokio::test]
    async fn test_reverse_insertion_order() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();
        db.query("CREATE person:1, movie:1").await.unwrap();

        // Insert directed FIRST, then acted_in — order doesn't matter for catch_up
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1);
    }

    #[tokio::test]
    async fn test_no_false_positive() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();
        db.query("CREATE person:1, person:2, movie:1, movie:2").await.unwrap();

        // Person 1 acted, Person 2 directed — different people, no match
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:2->directed->movie:1").await.unwrap();
        // Person 1 directed different movie — no match
        db.query("RELATE person:1->directed->movie:2").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0, "No valid pattern should match");
    }

    #[tokio::test]
    async fn test_multiple_matches() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();
        db.query("CREATE person:1, person:2, movie:1, movie:2").await.unwrap();

        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        db.query("RELATE person:2->acted_in->movie:2").await.unwrap();
        db.query("RELATE person:2->directed->movie:2").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 2, "Should have two matches");
    }

    #[tokio::test]
    async fn test_with_reverse_arrow_syntax() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();
        db.query("CREATE person:1, movie:1, person:2, movie:2").await.unwrap();

        db.query("RELATE movie:1<-acted_in<-person:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        db.query("RELATE movie:2<-acted_in<-person:2").await.unwrap();
        db.query("RELATE person:2->directed->movie:2").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 2, "Both pairs should match");
    }

    #[tokio::test]
    async fn test_with_complex_edge_ids() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();
        db.query("CREATE person:190, movie:1, movie:2").await.unwrap();

        db.query("RELATE person:190->directed:[person:190, movie:1]->movie:1").await.unwrap();
        db.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190").await.unwrap();
        db.query("RELATE person:190->directed:[person:190, movie:2]->movie:2").await.unwrap();
        db.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 2, "Should have two matches");
    }

    #[tokio::test]
    async fn test_real_data_interleaved() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();
        db.query("CREATE person:190, person:500, movie:1, movie:2").await.unwrap();

        db.query("RELATE person:190->directed:[person:190, movie:1]->movie:1").await.unwrap();
        db.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190").await.unwrap();
        db.query("RELATE person:190->directed:[person:190, movie:2]->movie:2").await.unwrap();
        db.query("RELATE movie:1<-acted_in:[movie:1, person:500]<-person:500").await.unwrap();
        db.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 2, "Should have two matches");
    }

    #[tokio::test]
    async fn test_concurrent_edge_creation() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:190, person:500, movie:1, movie:2").await.unwrap();

        let db2 = db.clone();
        let acting_task = tokio::spawn(async move {
            db2.query("RELATE movie:1<-acted_in<-person:190").await.unwrap();
            db2.query("RELATE movie:1<-acted_in<-person:500").await.unwrap();
            db2.query("RELATE movie:2<-acted_in<-person:190").await.unwrap();
        });

        let db3 = db.clone();
        let directing_task = tokio::spawn(async move {
            db3.query("RELATE person:190->directed->movie:1").await.unwrap();
            db3.query("RELATE person:190->directed->movie:2").await.unwrap();
        });

        acting_task.await.unwrap();
        directing_task.await.unwrap();

        let c_before = count_results(&db, "acted_and_directed").await;
        println!("Before catch-up: {c_before} matches");

        compiler.catch_up(&db).await.unwrap();

        let c_after = count_results(&db, "acted_and_directed").await;
        assert_eq!(c_after, 2, "Catch-up should find all matches");
    }

    #[tokio::test]
    async fn test_three_edge_pattern() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    u:user->has_rated->m:movie
                    m:movie<-acted_in<-p:person
                    p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as person
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE user:1").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("CREATE movie:2 SET title = 'Gran Torino'").await.unwrap();
        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE person:2 SET name = 'Morgan Freeman'").await.unwrap();

        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        db.query("RELATE person:2->acted_in->movie:1").await.unwrap();

        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        db.query("RELATE user:1->has_rated->movie:1").await.unwrap();
        compiler.catch_up(&db).await.unwrap();

        let c = count_results(&db, "acted_and_directed").await;
        assert_eq!(c, 1, "Only person:1 acted AND directed movie:1");

        let mut r = db.query("SELECT movie, person FROM acted_and_directed").await.unwrap();
        let rows: Vec<serde_json::Value> = r.take(0).unwrap();
        assert_eq!(rows[0]["movie"], "Unforgiven");
        assert_eq!(rows[0]["person"], "Clint Eastwood");
    }

    #[tokio::test]
    async fn test_three_edge_no_false_positive() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    u:user->has_rated->m:movie
                    m:movie<-acted_in<-p:person
                    p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as person
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE user:1").await.unwrap();
        db.query("CREATE movie:1 SET title = 'X'").await.unwrap();
        db.query("CREATE person:1 SET name = 'Actor'").await.unwrap();
        db.query("CREATE person:2 SET name = 'Director'").await.unwrap();

        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:2->directed->movie:1").await.unwrap();
        db.query("RELATE user:1->has_rated->movie:1").await.unwrap();

        compiler.catch_up(&db).await.unwrap();

        assert_eq!(
            count_results(&db, "acted_and_directed").await, 0,
            "Different person for acted_in vs directed should not match"
        );
    }

    #[tokio::test]
    async fn test_no_duplicate_on_retrigger() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as person
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1);

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1, "Catch-up should be idempotent");

        db.query("RELATE person:1->acted_in->movie:1 SET role = 'updated'").await.unwrap();
        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1, "Update should not create duplicate");
    }

    #[tokio::test]
    async fn test_recreate_after_delete() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as person
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1);

        db.query("DELETE acted_and_directed").await.unwrap();
        let after_delete = count_results(&db, "acted_and_directed").await;
        println!("After DELETE: {after_delete}");
        assert_eq!(after_delete, 0);

        let acted_in = count_results(&db, "acted_in").await;
        let directed = count_results(&db, "directed").await;
        println!("Source edges: acted_in={acted_in}, directed={directed}");

        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1, "Should be recreated after delete");
    }

    #[tokio::test]
    async fn test_pattern_without_actions() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                / -> m as movieId, m.title as movie, p as personId, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        let results = compiler.query_results(&db).await.unwrap();
        assert_eq!(results.len(), 1, "Should detect the match without any actions");
        assert_eq!(results[0]["movie"], "Unforgiven");
        assert_eq!(results[0]["actor"], "Clint Eastwood");
    }

    #[tokio::test]
    async fn test_pattern_without_actions_multiple_matches() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                / -> m.title as movie, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE person:2 SET name = 'Ben Affleck'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("CREATE movie:2 SET title = 'Argo'").await.unwrap();

        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        db.query("RELATE person:2->acted_in->movie:2").await.unwrap();
        db.query("RELATE person:2->directed->movie:2").await.unwrap();

        let results = compiler.query_results(&db).await.unwrap();
        assert_eq!(results.len(), 2);
        let actors: Vec<&str> = results.iter().map(|r| r["actor"].as_str().unwrap()).collect();
        assert!(actors.contains(&"Clint Eastwood"));
        assert!(actors.contains(&"Ben Affleck"));
    }

    #[tokio::test]
    async fn test_pattern_without_actions_no_false_positive() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                / -> m.title as movie, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1, person:2, movie:1").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:2->directed->movie:1").await.unwrap();

        let results = compiler.query_results(&db).await.unwrap();
        assert_eq!(results.len(), 0, "Different people should not match");
    }

    #[tokio::test]
    async fn test_pattern_with_multiple_actions() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                    + m->has_actor_director->p
                / -> m.title as movie, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        compiler.catch_up(&db).await.unwrap();

        assert_eq!(count_results(&db, "acted_and_directed").await, 1, "First action table should have a match");
        assert_eq!(count_results(&db, "has_actor_director").await, 1, "Second action table should have a match");

        let results = compiler.query_results(&db).await.unwrap();
        assert_eq!(results.len(), 2, "query_results should return from both action tables");
    }

    #[tokio::test]
    async fn test_check_edge_per_edge_matching() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();

        // Per-edge check: directed doesn't exist yet, no match
        compiler.check_edge(&db, "acted_in", "person:1", "movie:1").await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        // Per-edge check: now both exist, should match
        compiler.check_edge(&db, "directed", "person:1", "movie:1").await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1);
    }

    #[tokio::test]
    async fn test_check_edge_three_edge_pattern() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();

        let compiler = PatternCompiler::new(
            r#"
                /
                    u:user->has_rated->m:movie
                    m:movie<-acted_in<-p:person
                    p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as person
            "#,
        )
        .unwrap();

        compiler.execute(&db).await.unwrap();

        db.query("CREATE user:1").await.unwrap();
        db.query("CREATE movie:1 SET title = 'X'").await.unwrap();
        db.query("CREATE person:1 SET name = 'A'").await.unwrap();
        db.query("CREATE person:2 SET name = 'B'").await.unwrap();
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();
        db.query("RELATE person:2->acted_in->movie:1").await.unwrap();
        db.query("RELATE user:1->has_rated->movie:1").await.unwrap();

        // Per-edge check on has_rated — only person:1 acted AND directed
        compiler.check_edge(&db, "has_rated", "user:1", "movie:1").await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1);
    }
}
