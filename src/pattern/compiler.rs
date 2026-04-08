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

    /// Generate a catch-up query that finds all pattern instances by scanning edges.
    /// Uses the first edge as the driver and checks all other edges exist.
    fn compile_catch_up(&self) -> String {
        let driver = &self.edge_patterns[0];

        // Build alias variable assignments from the driver edge's in/out
        let mut alias_map: HashMap<String, String> = HashMap::new();
        let mut let_lines: Vec<String> = Vec::new();

        let assign = |alias: &str, field: &str, map: &mut HashMap<String, String>, lets: &mut Vec<String>| {
            let var = format!("$cu_{alias}");
            lets.push(format!("LET {var} = $row.{field}"));
            map.insert(alias.to_string(), var);
        };

        // SurrealDB RELATE A->edge->B stores: in=A (source), out=B (target)
        match driver.direction {
            Direction::Right => {
                if let Some(ref a) = driver.v1_alias_info.alias {
                    assign(a, "in", &mut alias_map, &mut let_lines);
                }
                if let Some(ref a) = driver.v2_alias_info.alias {
                    assign(a, "out", &mut alias_map, &mut let_lines);
                }
            }
            Direction::Left => {
                if let Some(ref a) = driver.v1_alias_info.alias {
                    assign(a, "out", &mut alias_map, &mut let_lines);
                }
                if let Some(ref a) = driver.v2_alias_info.alias {
                    assign(a, "in", &mut alias_map, &mut let_lines);
                }
            }
        }

        let mut inner_lines = let_lines;

        // Check all other edges
        for (j, check_edge) in self.edge_patterns.iter().enumerate() {
            if j == 0 {
                continue;
            }

            // SurrealDB: in=source(v1 for ->), out=target(v2 for ->)
            let (in_alias, out_alias) = match check_edge.direction {
                Direction::Right => (
                    check_edge.v1_alias_info.alias.as_ref(),
                    check_edge.v2_alias_info.alias.as_ref(),
                ),
                Direction::Left => (
                    check_edge.v2_alias_info.alias.as_ref(),
                    check_edge.v1_alias_info.alias.as_ref(),
                ),
            };

            let mut where_parts = Vec::new();
            if let Some(oa) = out_alias {
                if let Some(val) = alias_map.get(oa) {
                    where_parts.push(format!("out = {val}"));
                }
            }
            if let Some(ia) = in_alias {
                if let Some(val) = alias_map.get(ia) {
                    where_parts.push(format!("in = {val}"));
                }
            }
            if let Some(ref cond) = check_edge.conditions {
                where_parts.push(cond.clone());
            }

            let wc = if where_parts.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", where_parts.join(" AND "))
            };

            inner_lines.push(format!(
                "LET $chk_{j} = (SELECT * FROM {edge}{wc})",
                edge = check_edge.edge,
            ));
            inner_lines.push(format!("IF array::len($chk_{j}) == 0 {{ CONTINUE }}"));
        }

        // Fetch output fields and actions with deterministic IDs
        let (content_lets, content) = self.compile_content(&alias_map);
        inner_lines.extend(content_lets);
        for action in &self.actions {
            let from_val = alias_map.get(&action.from_alias).unwrap();
            let to_val = alias_map.get(&action.to_alias).unwrap();
            inner_lines.push(format!(
                "RELATE {from_val}->{edge}:[{from_val}, {to_val}]->{to_val}{content}",
                edge = action.edge,
            ));
        }

        let inner = inner_lines.join(";\n        ");
        format!(
            "FOR $row IN (SELECT in, out FROM {driver_table}) {{\n        {inner};\n    }}",
            driver_table = driver.edge,
        )
    }

    fn compile_event(&self, trigger_index: usize, trigger_edge: &EdgePattern) -> String {
        // Build alias map: alias_name -> $var_name (local variable)
        //
        // Direction semantics:
        //   Right (->): RELATE v1->edge->v2, so $after.in = v1, $after.out = v2
        //   Left  (<-): equiv RELATE v2->edge->v1, so $after.in = v2, $after.out = v1
        //
        // We assign $after.out/$after.in to named variables to avoid SurrealDB parser
        // confusing "$var.out->edge" (property access + arrow) with graph traversal.
        let mut alias_map: HashMap<String, String> = HashMap::new();
        let mut let_lines: Vec<String> = Vec::new();

        let assign_alias =
            |alias: &str, field: &str, alias_map: &mut HashMap<String, String>, let_lines: &mut Vec<String>| {
                let var_name = format!("$alias_{alias}");
                let_lines.push(format!("LET {var_name} = $after.{field}"));
                alias_map.insert(alias.to_string(), var_name);
            };

        // SurrealDB RELATE A->edge->B stores: in=A (source), out=B (target)
        match trigger_edge.direction {
            Direction::Right => {
                if let Some(ref alias) = trigger_edge.v1_alias_info.alias {
                    assign_alias(alias, "in", &mut alias_map, &mut let_lines);
                }
                if let Some(ref alias) = trigger_edge.v2_alias_info.alias {
                    assign_alias(alias, "out", &mut alias_map, &mut let_lines);
                }
            }
            Direction::Left => {
                if let Some(ref alias) = trigger_edge.v1_alias_info.alias {
                    assign_alias(alias, "out", &mut alias_map, &mut let_lines);
                }
                if let Some(ref alias) = trigger_edge.v2_alias_info.alias {
                    assign_alias(alias, "in", &mut alias_map, &mut let_lines);
                }
            }
        }

        // Build check queries for every other edge in the pattern
        let mut body_lines: Vec<String> = let_lines;

        for (j, check_edge) in self.edge_patterns.iter().enumerate() {
            if j == trigger_index {
                continue;
            }

            // SurrealDB: in=source(v1 for ->), out=target(v2 for ->)
            let (in_alias, out_alias) = match check_edge.direction {
                Direction::Right => (
                    check_edge.v1_alias_info.alias.as_ref(),
                    check_edge.v2_alias_info.alias.as_ref(),
                ),
                Direction::Left => (
                    check_edge.v2_alias_info.alias.as_ref(),
                    check_edge.v1_alias_info.alias.as_ref(),
                ),
            };

            let mut where_parts = Vec::new();

            if let Some(out_alias) = out_alias {
                if let Some(val) = alias_map.get(out_alias) {
                    where_parts.push(format!("out = {val}"));
                }
            }

            if let Some(in_alias) = in_alias {
                if let Some(val) = alias_map.get(in_alias) {
                    where_parts.push(format!("in = {val}"));
                }
            }

            if let Some(ref cond) = check_edge.conditions {
                where_parts.push(cond.clone());
            }

            let where_clause = if where_parts.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", where_parts.join(" AND "))
            };

            body_lines.push(format!(
                "LET $check_{j} = (SELECT * FROM {edge}{where_clause})",
                edge = check_edge.edge,
            ));
            body_lines.push(format!("IF array::len($check_{j}) == 0 {{ RETURN NONE }}"));
        }

        // Fetch output fields and build action RELATE statements
        let (content_lets, content) = self.compile_content(&alias_map);
        body_lines.extend(content_lets);
        for action in &self.actions {
            let from_val = alias_map
                .get(&action.from_alias)
                .cloned()
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.from_alias));
            let to_val = alias_map
                .get(&action.to_alias)
                .cloned()
                .unwrap_or_else(|| panic!("Unknown alias '{}' in action", action.to_alias));

            body_lines.push(format!(
                "RELATE {from_val}->{edge}:[{from_val}, {to_val}]->{to_val}{content}",
                edge = action.edge,
            ));
        }

        let body = body_lines.join(";\n        ");

        format!(
            "DEFINE EVENT pattern_check_{idx} ON TABLE {table} WHEN $event = \"CREATE\" THEN {{\n        {body};\n    }}",
            idx = trigger_index,
            table = trigger_edge.edge,
        )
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

}
