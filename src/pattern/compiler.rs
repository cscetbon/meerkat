use super::action::ActionPattern;
use super::matching::pattern_matcher::PatternMatcher;
use super::matching::types::{Direction, EdgePattern, Pattern};
use super::output::OutputMapping;
use super::parser;
use crate::utils::get_relations;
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
        for pattern_str in pattern_strs.iter() {
            relations.extend(get_relations(pattern_str.clone())?);
        }

        let patterns = PatternMatcher::parse_patterns(&relations)?;
        let actions = PatternMatcher::parse_actions(&action_strs)?;
        let outputs = PatternMatcher::parse_outputs(&output_strs)?;

        let edge_patterns: Vec<EdgePattern> = patterns
            .into_iter()
            .filter_map(|p| match p {
                Pattern::Edge(ep) => Some(ep),
            })
            .collect();

        Ok(Self {
            edge_patterns,
            actions,
            outputs,
        })
    }

    pub fn compile(&self) -> Vec<String> {
        let mut statements = Vec::new();

        for action in &self.actions {
            statements.push(format!(
                "DEFINE TABLE {table} CHANGEFEED 15m",
                table = action.edge
            ));
        }

        // Only create events when there are actions to trigger
        if !self.actions.is_empty() {
            for (i, trigger_edge) in self.edge_patterns.iter().enumerate() {
                statements.push(self.compile_event(i, trigger_edge));
            }
        }

        statements
    }

    pub async fn execute(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        let statements = self.compile();
        for stmt in &statements {
            debug!("Executing: {}", stmt);
            db.query(stmt.as_str()).await?;
        }
        Ok(())
    }

    pub async fn catch_up(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        if self.actions.is_empty() {
            return Ok(());
        }

        let edge_rows = self.collect_edge_rows(db).await?;
        if edge_rows.is_empty() || edge_rows[0].is_empty() {
            return Ok(());
        }

        let v1_indexes = Self::build_edge_indexes(&edge_rows);
        let action_query = self.compile_action_query();

        for (v1, v2) in &edge_rows[0] {
            let mut alias_values: HashMap<String, RecordId> = HashMap::new();
            if let Some(ref a) = self.edge_patterns[0].v1_alias_info.alias {
                alias_values.insert(a.clone(), v1.clone());
            }
            if let Some(ref a) = self.edge_patterns[0].v2_alias_info.alias {
                alias_values.insert(a.clone(), v2.clone());
            }

            if let Some(full_aliases) =
                self.find_match(&edge_rows, &v1_indexes, &alias_values, 1)
            {
                let mut query = db.query(&action_query);
                for (alias, id) in &full_aliases {
                    query = query.bind((format!("alias_{alias}"), id.clone()));
                }
                query.await?;
            }
        }
        Ok(())
    }

    pub async fn query_results(
        &self,
        db: &Surreal<Any>,
    ) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
        if !self.actions.is_empty() {
            let mut all_results = Vec::new();
            for action in &self.actions {
                let exprs = self.output_select_expr();
                let select = if exprs.is_empty() {
                    "*".to_string()
                } else {
                    exprs.join(", ")
                };
                let query = format!("SELECT {select} FROM {}", action.edge);
                let mut result = db.query(&query).await?;
                let rows: Vec<serde_json::Value> = result.take(0)?;
                all_results.extend(rows);
            }
            return Ok(all_results);
        }

        // No actions: do the join and fetch output fields directly
        let edge_rows = self.collect_edge_rows(db).await?;
        if edge_rows.is_empty() || edge_rows[0].is_empty() {
            return Ok(vec![]);
        }

        let v1_indexes = Self::build_edge_indexes(&edge_rows);
        let mut results = Vec::new();
        for (v1, v2) in &edge_rows[0] {
            let mut alias_values: HashMap<String, RecordId> = HashMap::new();
            if let Some(ref a) = self.edge_patterns[0].v1_alias_info.alias {
                alias_values.insert(a.clone(), v1.clone());
            }
            if let Some(ref a) = self.edge_patterns[0].v2_alias_info.alias {
                alias_values.insert(a.clone(), v2.clone());
            }

            if let Some(full_aliases) =
                self.find_match(&edge_rows, &v1_indexes, &alias_values, 1)
            {
                let row = self.fetch_match_output(db, &full_aliases).await?;
                results.push(row);
            }
        }

        Ok(results)
    }

    async fn collect_edge_rows(
        &self,
        db: &Surreal<Any>,
    ) -> Result<Vec<Vec<(RecordId, RecordId)>>, Box<dyn Error>> {
        #[derive(SurrealValue)]
        struct EdgeRow {
            #[surreal(rename = "in")]
            src: RecordId,
            out: RecordId,
        }

        let mut edge_rows = Vec::new();
        for ep in &self.edge_patterns {
            let mut result = db
                .query(format!("SELECT in, out FROM {}", ep.edge))
                .await?;
            let rows: Vec<EdgeRow> = result.take(0)?;
            let mapped: Vec<(RecordId, RecordId)> = rows
                .into_iter()
                .map(|r| match ep.direction {
                    Direction::Right => (r.src, r.out),
                    Direction::Left => (r.out, r.src),
                })
                .collect();
            edge_rows.push(mapped);
        }
        Ok(edge_rows)
    }

    async fn fetch_match_output(
        &self,
        db: &Surreal<Any>,
        alias_values: &HashMap<String, RecordId>,
    ) -> Result<serde_json::Value, Box<dyn Error>> {
        let alias_map: HashMap<String, String> = alias_values
            .keys()
            .map(|a| (a.clone(), format!("$alias_{a}")))
            .collect();

        let (content_lets, content) = self.compile_content(&alias_map);

        let return_obj = if content.is_empty() {
            let fields: Vec<String> = alias_map
                .iter()
                .map(|(alias, var)| format!("{alias}: {var}"))
                .collect();
            format!("{{ {} }}", fields.join(", "))
        } else {
            content
                .strip_prefix(" CONTENT ")
                .unwrap_or("{}")
                .to_string()
        };

        let mut lines = content_lets;
        lines.push(format!("RETURN {return_obj}"));
        let return_idx = lines.len() - 1;
        let query_str = lines.join(";\n");

        let mut query = db.query(&query_str);
        for (alias, id) in alias_values {
            query = query.bind((format!("alias_{alias}"), id.clone()));
        }

        let mut result = query.await?;
        let row: Option<serde_json::Value> = result.take(return_idx)?;
        Ok(row.unwrap_or(serde_json::Value::Null))
    }

    /// Build indexes on edge_rows for fast join lookups.
    /// Returns a HashMap keyed by v1 for each edge table (for filtering by known alias).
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

    /// Returns the completed alias map if a full match is found, or None.
    /// Uses v1_index for O(1) lookups when v1 alias is known.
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

        // If v1 alias is known, use the index for O(1) lookup
        if let Some(known_v1) = v1_alias.and_then(|a| aliases.get(a)) {
            if let Some(v2s) = v1_indexes[from].get(known_v1) {
                for v2 in v2s {
                    let v2_match = v2_alias
                        .map(|a| aliases.get(a).is_none_or(|known| known == v2))
                        .unwrap_or(true);
                    if v2_match {
                        let mut extended = aliases.clone();
                        if let Some(a) = v2_alias {
                            extended.entry(a.to_string()).or_insert_with(|| v2.clone());
                        }
                        if let Some(result) =
                            self.find_match(edge_rows, v1_indexes, &extended, from + 1)
                        {
                            return Some(result);
                        }
                    }
                }
            }
            return None;
        }

        // Fallback: scan all rows (when v1 alias is unknown)
        for (v1, v2) in &edge_rows[from] {
            let v1_match = v1_alias
                .map(|a| aliases.get(a).is_none_or(|known| known == v1))
                .unwrap_or(true);
            let v2_match = v2_alias
                .map(|a| aliases.get(a).is_none_or(|known| known == v2))
                .unwrap_or(true);

            if v1_match && v2_match {
                let mut extended = aliases.clone();
                if let Some(a) = v1_alias {
                    extended.entry(a.to_string()).or_insert_with(|| v1.clone());
                }
                if let Some(a) = v2_alias {
                    extended.entry(a.to_string()).or_insert_with(|| v2.clone());
                }
                if let Some(result) =
                    self.find_match(edge_rows, v1_indexes, &extended, from + 1)
                {
                    return Some(result);
                }
            }
        }
        None
    }

    fn compile_action_query(&self) -> String {
        let mut alias_map: HashMap<String, String> = HashMap::new();
        for ep in &self.edge_patterns {
            if let Some(ref a) = ep.v1_alias_info.alias {
                alias_map.entry(a.clone()).or_insert_with(|| format!("$alias_{a}"));
            }
            if let Some(ref a) = ep.v2_alias_info.alias {
                alias_map.entry(a.clone()).or_insert_with(|| format!("$alias_{a}"));
            }
        }
        self.compile_action(&alias_map)
    }

    /// Returns the action table names (used for polling).
    pub fn action_tables(&self) -> Vec<String> {
        self.actions.iter().map(|a| a.edge.clone()).collect()
    }

    /// Build the SELECT query for output fields from a given table.
    pub fn result_query(&self, table: &str) -> String {
        let exprs = self.output_select_expr();
        let select = if exprs.is_empty() {
            "*".to_string()
        } else {
            exprs.join(", ")
        };
        format!("SELECT {select} FROM {table}")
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

    fn compile_content(
        &self,
        alias_map: &HashMap<String, String>,
    ) -> (Vec<String>, String) {
        if self.outputs.is_empty() {
            return (vec![], String::new());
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
                let select_fields = fetch_fields.join(", ");
                let data_var = format!("$data_{}", output.alias);
                let_lines.push(format!(
                    "LET {data_var} = (SELECT {select_fields} FROM ONLY {alias_var})"
                ));

                for (field, rename) in &output.fields {
                    if field == "id" {
                        content_fields.push(format!("{rename}: {alias_var}"));
                    } else {
                        content_fields.push(format!("{rename}: {data_var}.{field}"));
                    }
                }
            } else {
                for (_, rename) in &output.fields {
                    content_fields.push(format!("{rename}: {alias_var}"));
                }
            }
        }

        let content = format!(" CONTENT {{ {} }}", content_fields.join(", "));
        (let_lines, content)
    }


    fn compile_event(&self, trigger_index: usize, trigger_edge: &EdgePattern) -> String {
        let mut alias_map: HashMap<String, String> = HashMap::new();
        let mut let_lines: Vec<String> = Vec::new();

        Self::assign_edge_aliases(trigger_edge, "$after", &mut alias_map, &mut let_lines);

        let remaining: Vec<usize> = (0..self.edge_patterns.len())
            .filter(|&i| i != trigger_index)
            .collect();
        let checks = self.compile_checks(&mut alias_map, &remaining);

        let body = [let_lines.join(";\n        "), checks]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(";\n        ");

        format!(
            "DEFINE EVENT pattern_check_{idx} ON TABLE {table} WHEN $event = \"CREATE\" THEN {{\n        {body};\n    }}",
            idx = trigger_index,
            table = trigger_edge.edge,
        )
    }

    /// SurrealDB RELATE A->edge->B stores: in=A, out=B
    fn assign_edge_aliases(
        edge: &EdgePattern,
        source: &str,
        alias_map: &mut HashMap<String, String>,
        let_lines: &mut Vec<String>,
    ) {
        let (v1_field, v2_field) = match edge.direction {
            Direction::Right => ("`in`", "out"),
            Direction::Left => ("out", "`in`"),
        };
        if let Some(ref a) = edge.v1_alias_info.alias {
            let var = format!("$alias_{a}");
            let_lines.push(format!("LET {var} = {source}.{v1_field}"));
            alias_map.insert(a.clone(), var);
        }
        if let Some(ref a) = edge.v2_alias_info.alias {
            let var = format!("$alias_{a}");
            let_lines.push(format!("LET {var} = {source}.{v2_field}"));
            alias_map.insert(a.clone(), var);
        }
    }

    fn edge_alias_fields(edge: &EdgePattern) -> (Option<&str>, Option<&str>) {
        match edge.direction {
            Direction::Right => (
                edge.v1_alias_info.alias.as_deref(),
                edge.v2_alias_info.alias.as_deref(),
            ),
            Direction::Left => (
                edge.v2_alias_info.alias.as_deref(),
                edge.v1_alias_info.alias.as_deref(),
            ),
        }
    }

    /// Compiles pattern checks using SurrealDB graph traversal (GraphEdgeScan).
    ///
    /// Convention: RELATE A->edge->B stores in=A, out=B
    /// - A->edge->B_table  returns B-type records reachable from A (forward traversal)
    /// - B<-edge<-A_table  returns A-type records reachable to B (reverse traversal)
    fn compile_checks(
        &self,
        alias_map: &mut HashMap<String, String>,
        remaining: &[usize],
    ) -> String {
        if remaining.is_empty() {
            return self.compile_action(alias_map);
        }

        let (pos, &edge_idx) = remaining
            .iter()
            .enumerate()
            .find(|&(_, &idx)| {
                let (in_a, out_a) = Self::edge_alias_fields(&self.edge_patterns[idx]);
                let in_known = in_a.is_some_and(|a| alias_map.contains_key(a));
                let out_known = out_a.is_some_and(|a| alias_map.contains_key(a));
                in_known || out_known
            })
            .expect("Pattern has disconnected edges — no resolvable edge found");

        let mut rest: Vec<usize> = remaining.to_vec();
        rest.remove(pos);

        let edge = &self.edge_patterns[edge_idx];
        let (in_alias, out_alias) = Self::edge_alias_fields(edge);
        // in = A side (v1 for Right), out = B side (v2 for Right)
        let (in_table, out_table) = match edge.direction {
            Direction::Right => (&edge.v1_table, &edge.v2_table),
            Direction::Left => (&edge.v2_table, &edge.v1_table),
        };

        let in_known = in_alias.is_some_and(|a| alias_map.contains_key(a));
        let out_known = out_alias.is_some_and(|a| alias_map.contains_key(a));

        if in_known && out_known {
            // Both known: check existence via graph traversal
            let in_val = alias_map.get(in_alias.unwrap()).unwrap().clone();
            let out_val = alias_map.get(out_alias.unwrap()).unwrap().clone();
            let next = self.compile_checks(alias_map, &rest);
            // A->edge->B_table contains B? (forward traversal from in-side)
            format!(
                "IF {out_val} IN {in_val}->{edge}->{out_table} {{\n        {next}\n    }}",
                edge = edge.edge,
            )
        } else if !in_known && in_alias.is_some() {
            // in unknown, out known: reverse traversal from out to find in values
            let out_val = alias_map.get(out_alias.unwrap()).unwrap().clone();
            let unknown_alias = in_alias.unwrap();
            let var = format!("$alias_{unknown_alias}");
            alias_map.insert(unknown_alias.to_string(), var.clone());
            let next = self.compile_checks(alias_map, &rest);
            // B<-edge<-A_table gives A values
            format!(
                "FOR {var} IN {out_val}<-{edge}<-{in_table} {{\n        \
                     {next};\n    \
                 }}",
                edge = edge.edge,
            )
        } else {
            // out unknown, in known: forward traversal from in to find out values
            let in_val = alias_map.get(in_alias.unwrap()).unwrap().clone();
            let unknown_alias = out_alias.unwrap();
            let var = format!("$alias_{unknown_alias}");
            alias_map.insert(unknown_alias.to_string(), var.clone());
            let next = self.compile_checks(alias_map, &rest);
            // A->edge->B_table gives B values
            format!(
                "FOR {var} IN {in_val}->{edge}->{out_table} {{\n        \
                     {next};\n    \
                 }}",
                edge = edge.edge,
            )
        }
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
            // RELATE with deterministic ID is idempotent — re-creating updates content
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

        assert!(statements.iter().any(|s| s.contains("DEFINE TABLE acted_and_directed CHANGEFEED")));
        assert!(!statements.iter().any(|s| s.contains("DEFINE INDEX")));

        let events: Vec<_> = statements.iter().filter(|s| s.contains("DEFINE EVENT")).collect();
        assert_eq!(events.len(), 2);
        for evt in &events {
            assert!(evt.contains("RELATE"));
            // Should use graph traversal, not SELECT...WHERE
            assert!(evt.contains("->") && evt.contains("IN "), "Events should use graph traversal");
        }

        println!("Generated statements:");
        for s in &statements {
            println!("---\n{}\n", s);
        }
    }

    async fn count_results(db: &Surreal<Any>, table: &str) -> usize {
        let mut result = db
            .query(format!("SELECT count() as c FROM {table} GROUP ALL"))
            .await
            .unwrap();
        let row: Option<serde_json::Value> = result.take(0).unwrap();
        row.and_then(|v| v["c"].as_u64())
            .unwrap_or(0) as usize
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

        db.query("CREATE person:1 SET name = 'Clint Eastwood'")
            .await
            .unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'")
            .await
            .unwrap();

        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();

        // Query output fields from result table
        let exprs = compiler.output_select_expr();
        assert_eq!(
            exprs,
            vec!["<string>movieId as movieId", "movie", "<string>personId as personId", "actor"]
        );

        // First check the edge was created at all
        let count = count_results(&db, "acted_and_directed").await;
        println!("Match count: {count}");
        assert_eq!(count, 1);

        let mut result = db
            .query("SELECT movie, actor FROM acted_and_directed")
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = result.take(0).unwrap();
        assert_eq!(rows.len(), 1);

        let row = &rows[0];
        println!("Row: {row}");
        assert_eq!(row["movie"], "Unforgiven");
        assert_eq!(row["actor"], "Clint Eastwood");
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

        db.query("CREATE person:1 SET name = 'Clint Eastwood'")
            .await
            .unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'")
            .await
            .unwrap();

        // Insert acted_in edge first (no match yet — directed doesn't exist)
        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        // Insert directed edge — this should trigger the pattern match
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();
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

        // Insert directed FIRST, then acted_in
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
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

        db.query("CREATE person:1, person:2, movie:1, movie:2")
            .await
            .unwrap();

        // Person 1 acted in movie 1, Person 2 directed movie 1
        // Different people — should NOT match
        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:2->directed->movie:1")
            .await
            .unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0, "Different people should not match");

        // Person 1 directed movie 2 (not the same movie they acted in)
        db.query("RELATE person:1->directed->movie:2")
            .await
            .unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 0, "Different movies should not match");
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

        db.query("CREATE person:1, person:2, movie:1, movie:2")
            .await
            .unwrap();

        // Person 1: acted_in + directed movie 1
        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();

        // Person 2: acted_in + directed movie 2
        db.query("RELATE person:2->acted_in->movie:2")
            .await
            .unwrap();
        db.query("RELATE person:2->directed->movie:2")
            .await
            .unwrap();

        assert_eq!(count_results(&db, "acted_and_directed").await, 2, "Should have two matches");
    }

    #[tokio::test]
    async fn test_with_reverse_arrow_syntax() {
        // Test using <-  syntax for acted_in (like the real VRL creates)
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

        db.query("CREATE person:1, movie:1, person:2, movie:2")
            .await
            .unwrap();

        // Use <- for acted_in and -> for directed (like real VRL)
        db.query("RELATE movie:1<-acted_in<-person:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        assert_eq!(
            count_results(&db, "acted_and_directed").await,
            1,
            "First pair should match"
        );

        db.query("RELATE movie:2<-acted_in<-person:2").await.unwrap();
        db.query("RELATE person:2->directed->movie:2").await.unwrap();

        assert_eq!(
            count_results(&db, "acted_and_directed").await,
            2,
            "Second pair should also match"
        );
    }

    #[tokio::test]
    async fn test_with_complex_edge_ids() {
        // Mimic real VRL: edges have array-based IDs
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

        // Pair 1: movie:1
        db.query("RELATE person:190->directed:[person:190, movie:1]->movie:1")
            .await
            .unwrap();
        db.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190")
            .await
            .unwrap();

        let c1 = count_results(&db, "acted_and_directed").await;
        println!("After pair 1: {c1} matches");

        // Pair 2: movie:2
        db.query("RELATE person:190->directed:[person:190, movie:2]->movie:2")
            .await
            .unwrap();
        db.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190")
            .await
            .unwrap();

        let c2 = count_results(&db, "acted_and_directed").await;
        println!("After pair 2: {c2} matches");

        assert_eq!(c2, 2, "Should have two matches");
    }

    #[tokio::test]
    async fn test_real_data_interleaved() {
        // Mimic the EXACT order from the real run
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

        db.query("CREATE person:190, person:500, movie:1, movie:2")
            .await
            .unwrap();

        // Exact order from debug log:
        db.query("RELATE person:190->directed:[person:190, movie:1]->movie:1 CONTENT {timestamp: '2020-01-01T21:22:23+00:00'}")
            .await.unwrap();
        db.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190 CONTENT {timestamp: '2020-01-01T21:22:23+00:00'}")
            .await.unwrap();

        let c = count_results(&db, "acted_and_directed").await;
        println!("After pair 1: {c}");

        db.query("RELATE person:190->directed:[person:190, movie:2]->movie:2 CONTENT {timestamp: '2020-01-01T21:22:23+00:00'}")
            .await.unwrap();
        db.query("RELATE movie:1<-acted_in:[movie:1, person:500]<-person:500 CONTENT {timestamp: '2020-01-01T21:22:23+00:00'}")
            .await.unwrap();
        db.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190 CONTENT {timestamp: '2020-01-01T21:22:23+00:00'}")
            .await.unwrap();

        let c = count_results(&db, "acted_and_directed").await;
        println!("After all: {c}");
        assert_eq!(c, 2, "Should have two matches");
    }

    #[tokio::test]
    async fn test_concurrent_edge_creation() {
        // Test with concurrent tasks, like the real run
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

        db.query("CREATE person:190, person:500, movie:1, movie:2")
            .await
            .unwrap();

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

        // Run catch-up to find matches missed due to concurrent event execution
        compiler.catch_up(&db).await.unwrap();

        let c_after = count_results(&db, "acted_and_directed").await;
        assert_eq!(c_after, 2, "Catch-up should find all matches");
    }

    #[tokio::test]
    async fn test_three_edge_pattern() {
        // 3-edge pattern: user rated a movie that was acted in AND directed by same person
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

        // Setup graph
        db.query("CREATE user:1").await.unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
        db.query("CREATE movie:2 SET title = 'Gran Torino'").await.unwrap();
        db.query("CREATE person:1 SET name = 'Clint Eastwood'").await.unwrap();
        db.query("CREATE person:2 SET name = 'Morgan Freeman'").await.unwrap();

        // Person 1 acted in and directed movie 1
        db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
        db.query("RELATE person:1->directed->movie:1").await.unwrap();

        // Person 2 only acted in movie 1 (no directed)
        db.query("RELATE person:2->acted_in->movie:1").await.unwrap();

        // No matches yet — no user rating
        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        // User rates movie 1 — should trigger match for person:1 (acted + directed)
        // but NOT person:2 (only acted, not directed)
        db.query("RELATE user:1->has_rated->movie:1").await.unwrap();

        // Run catch-up to ensure all matches found
        compiler.catch_up(&db).await.unwrap();

        let c = count_results(&db, "acted_and_directed").await;
        assert_eq!(c, 1, "Only person:1 acted AND directed movie:1");

        // Verify output content
        let mut r = db.query("SELECT movie, person FROM acted_and_directed").await.unwrap();
        let rows: Vec<serde_json::Value> = r.take(0).unwrap();
        assert_eq!(rows[0]["movie"], "Unforgiven");
        assert_eq!(rows[0]["person"], "Clint Eastwood");
    }

    #[tokio::test]
    async fn test_three_edge_no_false_positive() {
        // Ensure 3-edge pattern doesn't match when the intermediate alias (p) is different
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

        // Person 1 acted in movie 1, Person 2 directed movie 1
        // Different people — should NOT match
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

        // Run catch-up again — should NOT create a duplicate
        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1, "Catch-up should be idempotent");

        // Create another acted_in edge (update scenario) — event fires but should not duplicate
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

        // Delete the result edge
        db.query("DELETE acted_and_directed").await.unwrap();
        let after_delete = count_results(&db, "acted_and_directed").await;
        println!("After DELETE: {after_delete}");
        assert_eq!(after_delete, 0);

        // Verify source edges still exist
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

        db.query("CREATE person:1 SET name = 'Clint Eastwood'")
            .await
            .unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'")
            .await
            .unwrap();

        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();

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

        db.query("CREATE person:1 SET name = 'Clint Eastwood'")
            .await
            .unwrap();
        db.query("CREATE person:2 SET name = 'Ben Affleck'")
            .await
            .unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'")
            .await
            .unwrap();
        db.query("CREATE movie:2 SET title = 'Argo'")
            .await
            .unwrap();

        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:2->acted_in->movie:2")
            .await
            .unwrap();
        db.query("RELATE person:2->directed->movie:2")
            .await
            .unwrap();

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

        db.query("CREATE person:1, person:2, movie:1")
            .await
            .unwrap();

        // Person 1 acted, Person 2 directed — different people, no match
        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:2->directed->movie:1")
            .await
            .unwrap();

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

        db.query("CREATE person:1 SET name = 'Clint Eastwood'")
            .await
            .unwrap();
        db.query("CREATE movie:1 SET title = 'Unforgiven'")
            .await
            .unwrap();

        db.query("RELATE person:1->acted_in->movie:1")
            .await
            .unwrap();
        db.query("RELATE person:1->directed->movie:1")
            .await
            .unwrap();

        assert_eq!(
            count_results(&db, "acted_and_directed").await,
            1,
            "First action table should have a match"
        );
        assert_eq!(
            count_results(&db, "has_actor_director").await,
            1,
            "Second action table should have a match"
        );

        let results = compiler.query_results(&db).await.unwrap();
        assert_eq!(results.len(), 2, "query_results should return from both action tables");
    }
}
