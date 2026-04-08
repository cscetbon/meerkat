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

    /// Generate all DEFINE statements (events + changefeed)
    pub fn compile(&self) -> Vec<String> {
        let mut statements = Vec::new();

        // Enable CHANGEFEED on action result tables
        for action in &self.actions {
            statements.push(format!(
                "DEFINE TABLE {table} CHANGEFEED 1h",
                table = action.edge
            ));
        }

        // For each edge in the pattern, generate a DEFINE EVENT on that edge table
        for (i, trigger_edge) in self.edge_patterns.iter().enumerate() {
            statements.push(self.compile_event(i, trigger_edge));
        }

        statements
    }

    /// Execute all compiled statements against the database
    pub async fn execute(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        let statements = self.compile();
        for stmt in &statements {
            debug!("Executing: {}", stmt);
            db.query(stmt.as_str()).await?;
        }
        Ok(())
    }

    /// Run catch-up queries to find matches missed by concurrent event execution.
    /// Call this after all edges have been ingested.
    pub async fn catch_up(&self, db: &Surreal<Any>) -> Result<(), Box<dyn Error>> {
        let query = self.compile_catch_up();
        debug!("Running catch-up: {}", query);
        db.query(query.as_str()).await?;
        Ok(())
    }

    /// Return the table names that actions create edges in (for CHANGEFEED consumption)
    pub fn result_tables(&self) -> Vec<String> {
        self.actions.iter().map(|a| a.edge.clone()).collect()
    }

    /// Build SELECT expressions for querying result tables.
    /// RecordId fields (id) are cast to strings for serialization.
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

    /// Build LET statements to fetch output fields and a CONTENT clause using them.
    /// Returns (let_lines, content_clause).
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

            // Collect non-id fields that need fetching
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

    /// Generate a catch-up query that scans the first edge table and checks all others.
    fn compile_catch_up(&self) -> String {
        let driver = &self.edge_patterns[0];
        let mut alias_map: HashMap<String, String> = HashMap::new();
        let mut let_lines: Vec<String> = Vec::new();

        Self::assign_edge_aliases(driver, "$row", &mut alias_map, &mut let_lines);

        let remaining: Vec<usize> = (1..self.edge_patterns.len()).collect();
        let checks = self.compile_checks(&mut alias_map, &remaining, "CONTINUE");

        let inner = [let_lines.join(";\n        "), checks]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(";\n        ");

        format!(
            "FOR $row IN (SELECT in, out FROM {table}) {{\n        {inner};\n    }}",
            table = driver.edge,
        )
    }

    fn compile_event(&self, trigger_index: usize, trigger_edge: &EdgePattern) -> String {
        let mut alias_map: HashMap<String, String> = HashMap::new();
        let mut let_lines: Vec<String> = Vec::new();

        Self::assign_edge_aliases(trigger_edge, "$after", &mut alias_map, &mut let_lines);

        let remaining: Vec<usize> = (0..self.edge_patterns.len())
            .filter(|&i| i != trigger_index)
            .collect();
        let checks = self.compile_checks(&mut alias_map, &remaining, "RETURN NONE");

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

    /// Assign alias variables from an edge record's in/out fields.
    /// `source` is the record variable prefix (e.g. "$after" or "$row").
    fn assign_edge_aliases(
        edge: &EdgePattern,
        source: &str,
        alias_map: &mut HashMap<String, String>,
        let_lines: &mut Vec<String>,
    ) {
        // SurrealDB RELATE A->edge->B stores: in=A (source), out=B (target)
        let (v1_field, v2_field) = match edge.direction {
            Direction::Right => ("in", "out"),
            Direction::Left => ("out", "in"),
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

    /// Get the (in_alias, out_alias) for a check edge based on its direction.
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

    /// Recursively generate SurrealQL that checks remaining edges and emits actions.
    ///
    /// For each edge:
    /// - Both aliases known → existence check (IF empty, abort)
    /// - One alias unknown → FOR loop to discover candidates, then recurse
    ///
    /// `abort` is "RETURN NONE" in events, "CONTINUE" inside FOR loops.
    fn compile_checks(
        &self,
        alias_map: &mut HashMap<String, String>,
        remaining: &[usize],
        abort: &str,
    ) -> String {
        if remaining.is_empty() {
            return self.compile_action(alias_map);
        }

        // Find the first edge that has at least one known alias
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

        let in_known = in_alias.is_some_and(|a| alias_map.contains_key(a));
        let out_known = out_alias.is_some_and(|a| alias_map.contains_key(a));

        let mut where_parts = Vec::new();
        if let Some(a) = out_alias {
            if let Some(val) = alias_map.get(a) {
                where_parts.push(format!("out = {val}"));
            }
        }
        if let Some(a) = in_alias {
            if let Some(val) = alias_map.get(a) {
                where_parts.push(format!("in = {val}"));
            }
        }
        if let Some(ref cond) = edge.conditions {
            where_parts.push(cond.clone());
        }
        let where_clause = if where_parts.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", where_parts.join(" AND "))
        };

        if in_known && out_known {
            // Both known: existence check
            let check = format!(
                "LET $chk_{edge_idx} = (SELECT * FROM {edge}{where_clause});\n        \
                 IF array::len($chk_{edge_idx}) == 0 {{ {abort} }}",
                edge = edge.edge,
            );
            let next = self.compile_checks(alias_map, &rest, abort);
            if next.is_empty() {
                check
            } else {
                format!("{check};\n        {next}")
            }
        } else {
            // One unknown: discover via FOR loop
            let (unknown_alias, unknown_field) = if !in_known && in_alias.is_some() {
                (in_alias.unwrap(), "in")
            } else {
                (out_alias.unwrap(), "out")
            };

            let var = format!("$alias_{unknown_alias}");
            alias_map.insert(unknown_alias.to_string(), var.clone());

            // Inside the FOR loop, abort becomes CONTINUE (skip this candidate)
            let inner = self.compile_checks(alias_map, &rest, "CONTINUE");
            let inner_block = if inner.is_empty() {
                self.compile_action(alias_map)
            } else {
                inner
            };

            // Clean up alias_map so sibling branches don't see this discovery
            // (not needed here since we consume `rest`, but good practice)

            format!(
                "FOR $row_{edge_idx} IN (SELECT {unknown_field} as val FROM {edge}{where_clause}) {{\n        \
                     LET {var} = $row_{edge_idx}.val;\n        \
                     {inner_block};\n    \
                 }}",
                edge = edge.edge,
            )
        }
    }

    /// Generate the action RELATE statements with dedup check and output CONTENT.
    /// Only creates the result edge if it doesn't already exist.
    /// If deleted and conditions are met again, it will be recreated.
    fn compile_action(&self, alias_map: &HashMap<String, String>) -> String {
        let (content_lets, content) = self.compile_content(alias_map);
        let mut lines = content_lets;
        for (i, action) in self.actions.iter().enumerate() {
            let from_val = alias_map
                .get(&action.from_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.from_alias));
            let to_val = alias_map
                .get(&action.to_alias)
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.to_alias));
            // Skip if this match was already recorded
            lines.push(format!(
                "LET $exists_{i} = (SELECT * FROM {edge} WHERE in = {from_val} AND out = {to_val} LIMIT 1)",
                edge = action.edge,
            ));
            lines.push(format!(
                "IF array::len($exists_{i}) == 0 {{ RELATE {from_val}->{edge}:[{from_val}, {to_val}]->{to_val}{content} }}",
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

        // Should have: 1 CHANGEFEED + 2 DEFINE EVENTs
        assert_eq!(statements.len(), 3);

        // First statement: CHANGEFEED on result table
        assert!(statements[0].contains("DEFINE TABLE acted_and_directed CHANGEFEED"));

        // Events on acted_in and directed
        assert!(statements[1].contains("ON TABLE acted_in"));
        assert!(statements[2].contains("ON TABLE directed"));

        // Both events should check the other edge and RELATE
        for stmt in &statements[1..] {
            assert!(stmt.contains("RELATE"));
            assert!(stmt.contains("acted_and_directed"));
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

        // Simulate concurrent tasks like the real run
        let db2 = db.clone();
        let acting_task = tokio::spawn(async move {
            // Acting source: creates acted_in edges
            db2.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190").await.unwrap();
            db2.query("RELATE movie:1<-acted_in:[movie:1, person:500]<-person:500").await.unwrap();
            db2.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190").await.unwrap();
        });

        let db3 = db.clone();
        let directing_task = tokio::spawn(async move {
            // Directing source: creates directed edges
            db3.query("RELATE person:190->directed:[person:190, movie:1]->movie:1").await.unwrap();
            db3.query("RELATE person:190->directed:[person:190, movie:2]->movie:2").await.unwrap();
        });

        acting_task.await.unwrap();
        directing_task.await.unwrap();

        let c_before = count_results(&db, "acted_and_directed").await;
        println!("Before catch-up: {c_before} matches");

        // Run catch-up to find matches missed due to concurrent event execution
        compiler.catch_up(&db).await.unwrap();

        let c_after = count_results(&db, "acted_and_directed").await;
        println!("After catch-up: {c_after} matches");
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
        assert_eq!(count_results(&db, "acted_and_directed").await, 0);

        // Catch-up should recreate it since source edges still exist
        compiler.catch_up(&db).await.unwrap();
        assert_eq!(count_results(&db, "acted_and_directed").await, 1, "Should be recreated after delete");
    }
}
