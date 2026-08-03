//! Write-path batching. Converts VRL `_meerkat_` graph output into SurrealQL
//! statements with bound content, and flushes batches as a single round trip.
//!
//! Content is *bound*, never interpolated: inlining a multi-KB record into the
//! statement text forces the server to re-parse it on every write.

use crate::utils::{get_node_id, is_absent_or_null};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::ToSql;
use tracing::error;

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

    crate::metrics::record_write();
    let mut query = db.query(sql);
    for stmt in &stmts {
        for (name, value) in &stmt.binds {
            query = query.bind((name.clone(), value.clone()));
        }
    }

    let mut response = match query.await {
        Ok(r) => r,
        Err(err) => {
            error!("Batch write failed ({} statements): {err}", stmts.len());
            return;
        }
    };

    for (idx, stmt) in stmts.iter().enumerate() {
        let before: Option<serde_json::Value> = response.take(idx).unwrap_or(None);
        let before_state = if is_absent_or_null(&before) {
            None
        } else {
            before
        };
        match &stmt.kind {
            StmtKind::Vertex { id } => {
                touched_vertices
                    .lock()
                    .unwrap()
                    .insert(id.clone(), before_state);
            }
            StmtKind::Edge {
                table,
                in_id,
                out_id,
            } => {
                touched_edges.lock().unwrap().insert(
                    (table.clone(), in_id.clone(), out_id.clone()),
                    before_state,
                );
            }
        }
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

    /// Bind-name counter, shared so names stay unique within a batch.
    pub(crate) fn seq_handle(&mut self) -> &mut u64 {
        &mut self.seq
    }

    pub(crate) async fn push(&mut self, stmts: Vec<Stmt>) {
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
            let stmts = build_statements(&gd, b.seq_handle());
            b.push(stmts).await;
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
