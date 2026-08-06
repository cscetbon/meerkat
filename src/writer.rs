//! Write-path batching. Converts VRL `_meerkat_` graph output into SurrealQL
//! statements with bound content, and flushes batches as a single round trip.
//!
//! Content is *bound*, never interpolated: inlining a multi-KB record into the
//! statement text forces the server to re-parse it on every write.

use crate::utils::{get_node_id, is_absent_or_null};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::ToSql;
use tokio_retry::strategy::{ExponentialBackoff, jitter};
use tracing::error;

/// Errors that fail identically on every attempt — retrying only burns the
/// backoff budget; validation/query failures are ours, not the server's.
fn is_permanent(e: &surrealdb::Error) -> bool {
    e.is_query() || e.is_validation() || e.is_not_allowed()
}

/// Map of touched edge connections `(table, in_id, out_id)` to their `before_state`
/// captured at write time. `None` = genuinely new edge; `Some(old)` = updated edge.
pub type TouchedEdgeMap =
    Arc<Mutex<HashMap<(String, String, String), Option<serde_json::Value>>>>;

/// Map of touched vertex IDs (e.g. "person:1") to their `before_state` captured at
/// write time. `None` = genuinely new vertex; `Some(old)` = updated vertex.
pub type TouchedVertexMap = Arc<Mutex<HashMap<String, Option<serde_json::Value>>>>;

#[derive(Debug)]
pub(crate) enum StmtKind {
    Vertex {
        id: String,
    },
    Edge {
        table: String,
        in_id: String,
        out_id: String,
    },
}

#[derive(Debug)]
pub(crate) struct Stmt {
    pub sql: String,
    pub binds: Vec<(String, serde_json::Value)>,
    pub kind: StmtKind,
}

/// Build the statements for one VRL record. Vertices come first so that an
/// edge in the same batch always sees its endpoints.
pub(crate) fn build_statements(graph_data: &serde_json::Value, seq: &mut u64) -> Vec<Stmt> {
    let mut stmts = Vec::new();

    for vertex in graph_data["vertices"].as_array().into_iter().flatten() {
        let id_sql = get_node_id(vertex, "id").to_sql();
        let mut content = vertex["content"].clone();
        crate::handle_timestamp(&mut content);
        let name = format!("c{seq}");
        *seq += 1;
        stmts.push(Stmt {
            sql: format!("UPSERT {id_sql} MERGE ${name} RETURN BEFORE"),
            binds: vec![(name, content)],
            kind: StmtKind::Vertex { id: id_sql },
        });
    }

    for edge in graph_data["edges"].as_array().into_iter().flatten() {
        let from = get_node_id(edge, "from").to_sql();
        let to = get_node_id(edge, "to").to_sql();
        let id = get_node_id(&edge["content"], "id").to_sql();
        let direction = edge["direction"].as_str().unwrap_or("->");
        let mut content = edge["content"].clone();
        crate::handle_timestamp(&mut content);
        if let Some(m) = content.as_object_mut() {
            m.remove("id");
        }
        let name = format!("c{seq}");
        *seq += 1;
        let relation = format!("{from}{direction}{id}{direction}{to}");
        let table = id.split_once(':').map(|(t, _)| t).unwrap_or("").to_string();
        let (in_id, out_id) = if direction == "<-" {
            (to.clone(), from.clone())
        } else {
            (from.clone(), to.clone())
        };
        stmts.push(Stmt {
            sql: format!("RELATE {relation} CONTENT ${name} RETURN BEFORE"),
            binds: vec![(name, content)],
            kind: StmtKind::Edge {
                table,
                in_id,
                out_id,
            },
        });
    }

    stmts
}

/// Send a batch as one round trip and record before-states into the touched maps.
///
/// Uses a manual retry loop instead of `tokio_retry::RetryIf`. The old
/// `RetryIf::spawn` closure captured `stmts` by reference so it could be
/// called again on retry, which forced it to `.clone()` every bind value on
/// *every* invocation — including the guaranteed first one, the
/// overwhelmingly common case where no retry ever happens. Here, `stmts`
/// stays owned by this function throughout (never moved away), so each
/// attempt clones bind values fresh from it only when an attempt is actually
/// made — i.e. once on the (near-universal) success path, same as before,
/// but without `RetryIf`'s closure-recreation overhead, and clearly only
/// paying the clone cost per real attempt rather than defensively.
pub(crate) async fn flush(
    db: &Surreal<Any>,
    stmts: Vec<Stmt>,
    touched_edges: &TouchedEdgeMap,
    touched_vertices: &TouchedVertexMap,
) {
    if stmts.is_empty() {
        return;
    }
    let sql = stmts
        .iter()
        .map(|s| s.sql.as_str())
        .collect::<Vec<_>>()
        .join(";\n");

    let mut strategy = ExponentialBackoff::from_millis(500)
        .max_delay(Duration::from_secs(64))
        .map(jitter)
        .take(10);

    let mut response = loop {
        crate::metrics::record_write();
        let mut query = db.query(sql.clone());
        for stmt in &stmts {
            for (name, value) in &stmt.binds {
                query = query.bind((name.clone(), value.clone()));
            }
        }
        match query.await {
            Ok(r) => break r,
            Err(e) => {
                if is_permanent(&e) {
                    error!("Batch write failed ({} statements): {e}", stmts.len());
                    return;
                }
                match strategy.next() {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => {
                        error!("Batch write failed ({} statements): {e}", stmts.len());
                        return;
                    }
                }
            }
        }
    };

    // SurrealDB reports per-statement failures inside an otherwise-Ok response.
    // Without this, a failed write would be recorded as a successful one with
    // before_state = None, and the matcher would treat it as a new entity.
    let failed = response.take_errors();
    if !failed.is_empty() {
        for (idx, err) in &failed {
            let sql = stmts.get(*idx).map(|s| s.sql.as_str()).unwrap_or("?");
            error!("Statement {idx} failed: {err} — {sql}");
        }
    }

    // Collect updates locally first so each touched map is locked exactly
    // once for the whole batch, instead of once per statement.
    let mut new_vertices = Vec::new();
    let mut new_edges = Vec::new();
    for (idx, stmt) in stmts.iter().enumerate() {
        if failed.contains_key(&idx) {
            continue;
        }
        let before: Option<serde_json::Value> = response.take(idx).unwrap_or(None);
        let before_state = if is_absent_or_null(&before) {
            None
        } else {
            before
        };
        match &stmt.kind {
            StmtKind::Vertex { id } => {
                new_vertices.push((id.clone(), before_state));
            }
            StmtKind::Edge {
                table,
                in_id,
                out_id,
            } => {
                new_edges.push((
                    (table.clone(), in_id.clone(), out_id.clone()),
                    before_state,
                ));
            }
        }
    }
    if !new_vertices.is_empty() {
        touched_vertices.lock().unwrap().extend(new_vertices);
    }
    if !new_edges.is_empty() {
        touched_edges.lock().unwrap().extend(new_edges);
    }
}

/// Statements buffered before a flush. Sized so a batch stays well under
/// SurrealDB's query-size limits while amortizing round-trip cost.
const BATCH_SIZE: usize = 256;

/// Accumulates statements across records and flushes them in batches.
pub(crate) struct Batcher {
    db: Surreal<Any>,
    touched_edges: TouchedEdgeMap,
    touched_vertices: TouchedVertexMap,
    buffer: Vec<Stmt>,
    seq: u64,
}

impl Batcher {
    pub(crate) fn new(
        db: Surreal<Any>,
        touched_edges: TouchedEdgeMap,
        touched_vertices: TouchedVertexMap,
    ) -> Self {
        Self {
            db,
            touched_edges,
            touched_vertices,
            buffer: Vec::new(),
            seq: 0,
        }
    }

    /// Build and buffer the statements for one VRL record.
    pub(crate) async fn push_record(&mut self, graph_data: &serde_json::Value) {
        let stmts = build_statements(graph_data, &mut self.seq);
        self.buffer.extend(stmts);
        if self.buffer.len() >= BATCH_SIZE {
            self.flush_now().await;
        }
    }

    pub(crate) async fn finish(mut self) {
        self.flush_now().await;
    }

    async fn flush_now(&mut self) {
        let batch = std::mem::take(&mut self.buffer);
        // Bind names only need to be unique within a batch.
        self.seq = 0;
        flush(
            &self.db,
            batch,
            &self.touched_edges,
            &self.touched_vertices,
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn graph_data() -> serde_json::Value {
        serde_json::json!({
            "vertices": [
                { "id": { "person": 1 }, "content": { "name": "Keanu" } }
            ],
            "edges": [
                {
                    "from": { "person": 1 },
                    "to": { "movie": 9 },
                    "direction": "->",
                    "content": { "id": { "acted_in": 5 } }
                }
            ]
        })
    }

    #[test]
    fn builds_vertices_before_edges() {
        let mut seq = 0u64;
        let stmts = build_statements(&graph_data(), &mut seq);
        assert_eq!(stmts.len(), 2, "one vertex + one edge");
        assert!(
            matches!(stmts[0].kind, StmtKind::Vertex { .. }),
            "vertices must be ordered before edges so RELATE sees its endpoints"
        );
        assert!(matches!(stmts[1].kind, StmtKind::Edge { .. }));
    }

    #[test]
    fn binds_content_instead_of_inlining_it() {
        let mut seq = 0u64;
        let stmts = build_statements(&graph_data(), &mut seq);
        assert!(
            !stmts[0].sql.contains("Keanu"),
            "content must be bound, not interpolated into the statement text"
        );
        assert!(stmts[0].sql.contains("$c0"), "expected bind placeholder");
        assert_eq!(stmts[0].binds.len(), 1);
        assert_eq!(stmts[0].binds[0].0, "c0");
    }

    #[tokio::test]
    async fn flush_reports_error_after_exhausting_retries() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("t").use_db("t").await.unwrap();
        let te: TouchedEdgeMap = Arc::new(Mutex::new(HashMap::new()));
        let tv: TouchedVertexMap = Arc::new(Mutex::new(HashMap::new()));

        // Genuinely unparseable: SurrealDB rejects the whole batch at await
        // with a validation error, which retrying cannot fix.
        // (Note: "THIS IS NOT SURREALQL" is *valid* — it parses as an
        // `IS NOT` comparison yielding false. Picking a real syntax error
        // matters here.)
        let stmts = vec![Stmt {
            sql: "SELECT FROM WHERE".to_string(),
            binds: vec![],
            kind: StmtKind::Vertex {
                id: "person:1".to_string(),
            },
        }];
        let start = std::time::Instant::now();
        flush(&db, stmts, &te, &tv).await;
        assert!(
            tv.lock().unwrap().is_empty(),
            "failed batch records nothing"
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "permanent query errors must not be retried with full backoff"
        );
    }

    /// A statement can fail *inside* an otherwise-Ok response. Such a
    /// statement must not be recorded as a successful write — doing so would
    /// hand the matcher a before_state of None, i.e. "this is a new entity",
    /// for a row that was never written.
    #[tokio::test]
    async fn per_statement_failure_is_not_recorded_as_a_write() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("t").use_db("t").await.unwrap();
        let te: TouchedEdgeMap = Arc::new(Mutex::new(HashMap::new()));
        let tv: TouchedVertexMap = Arc::new(Mutex::new(HashMap::new()));

        let stmts = vec![
            // Parses fine, but the bind is never supplied → fails at execution.
            Stmt {
                sql: "UPSERT person:1 MERGE $nonexistent RETURN BEFORE".to_string(),
                binds: vec![],
                kind: StmtKind::Vertex {
                    id: "person:1".to_string(),
                },
            },
            Stmt {
                sql: "UPSERT person:2 MERGE $c0 RETURN BEFORE".to_string(),
                binds: vec![("c0".to_string(), serde_json::json!({ "n": 1 }))],
                kind: StmtKind::Vertex {
                    id: "person:2".to_string(),
                },
            },
        ];
        flush(&db, stmts, &te, &tv).await;

        let touched = tv.lock().unwrap();
        assert!(
            !touched.contains_key("person:1"),
            "the failed statement must not be recorded"
        );
        assert!(
            touched.contains_key("person:2"),
            "the successful statement in the same batch must still be recorded"
        );
    }

    #[tokio::test]
    async fn batcher_flushes_at_threshold_and_on_finish() {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("t").use_db("t").await.unwrap();
        let te: TouchedEdgeMap = Arc::new(Mutex::new(HashMap::new()));
        let tv: TouchedVertexMap = Arc::new(Mutex::new(HashMap::new()));

        let mut b = Batcher::new(db.clone(), te.clone(), tv.clone());
        // 300 vertex statements > BATCH_SIZE (256) → one automatic flush.
        for i in 0..300 {
            let gd = serde_json::json!({
                "vertices": [ { "id": { "person": i }, "content": { "n": i } } ],
                "edges": []
            });
            b.push_record(&gd).await;
        }
        assert_eq!(tv.lock().unwrap().len(), 256, "threshold flush wrote 256");
        b.finish().await;
        assert_eq!(tv.lock().unwrap().len(), 300, "finish flushed the tail");
    }

    #[test]
    fn bind_names_are_unique_across_a_batch() {
        let mut seq = 0u64;
        let a = build_statements(&graph_data(), &mut seq);
        let b = build_statements(&graph_data(), &mut seq);
        let names: Vec<&str> = a
            .iter()
            .chain(b.iter())
            .flat_map(|s| s.binds.iter().map(|(n, _)| n.as_str()))
            .collect();
        let unique: std::collections::HashSet<_> = names.iter().collect();
        assert_eq!(
            names.len(),
            unique.len(),
            "bind names must not collide in a batch"
        );
    }
}
