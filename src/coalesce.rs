//! Query coalescing.
//!
//! Measured on SurrealDB 3.0.5 (`kv-mem`): issuing 2000 traversal checks one
//! per round trip takes ~187 ms, while the same 2000 statements sent 250 at a
//! time take ~32 ms — ~6x. Binding parameters instead of formatting the SQL
//! text made no measurable difference, so the cost is per-round-trip
//! dispatch, not parsing.
//!
//! `drain_and_match` already polls every `check_edge` concurrently in a single
//! `join_all`. Those futures therefore all enqueue their query and park before
//! the coalescer task next runs, which lets it pick them up in one batch
//! without any timer — and without the matching logic knowing it happened.
//!
//! A batch of one behaves exactly like a direct query, so paths that issue
//! queries sequentially (the sweep, the tests) are unaffected.

use std::collections::HashMap;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tokio::sync::{mpsc, oneshot};
use tracing::debug;

/// Upper bound on statements per round trip.
const MAX_BATCH: usize = 256;

/// How a statement's result should be taken. SurrealDB's `Response::take`
/// is typed, and the two shapes are not interchangeable: `Option<Value>`
/// errors on a multi-element array, while `Vec<Value>` does not accept a bare
/// object. Each caller knows which its statement produces.
#[derive(Clone, Copy)]
pub(crate) enum Take {
    /// A single value (e.g. `RETURN { .. }`). Yields `Null` when absent.
    Single,
    /// A list (e.g. a traversal). Yields an empty array when absent.
    Many,
}

struct Job {
    stmts: Vec<String>,
    /// Index *within this job's own statements* whose result the caller wants.
    want: usize,
    take: Take,
    reply: oneshot::Sender<serde_json::Value>,
}

/// Batches concurrently-issued queries into multi-statement round trips.
pub(crate) struct Coalescer {
    tx: mpsc::UnboundedSender<Job>,
}

impl Coalescer {
    pub(crate) fn new(db: Surreal<Any>) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Job>();
        tokio::spawn(async move {
            loop {
                // Block until there is at least one job...
                let Some(first) = rx.recv().await else { break };
                let mut batch = vec![first];
                // ...then take everything else already queued. Concurrent
                // callers parked on their oneshot have already enqueued by now.
                while batch.len() < MAX_BATCH {
                    match rx.try_recv() {
                        Ok(j) => batch.push(j),
                        Err(_) => break,
                    }
                }
                flush(&db, batch).await;
            }
        });
        Self { tx }
    }

    /// Run `stmts` as part of a batch and return the result of statement
    /// `want`. `Take::Many` yields a JSON array, `Take::Single` a bare value;
    /// both yield the empty form if the statement failed.
    pub(crate) async fn query(
        &self,
        stmts: Vec<String>,
        want: usize,
        take: Take,
    ) -> serde_json::Value {
        let empty = || match take {
            Take::Single => serde_json::Value::Null,
            Take::Many => serde_json::Value::Array(Vec::new()),
        };
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(Job { stmts, want, take, reply })
            .is_err()
        {
            return empty();
        }
        rx.await.unwrap_or_else(|_| empty())
    }
}

fn empty_for(take: Take) -> serde_json::Value {
    match take {
        Take::Single => serde_json::Value::Null,
        Take::Many => serde_json::Value::Array(Vec::new()),
    }
}

async fn flush(db: &Surreal<Any>, batch: Vec<Job>) {
    // Offset of each job's first statement within the combined query.
    let mut offsets = Vec::with_capacity(batch.len());
    let mut sql = String::new();
    let mut n = 0usize;
    for job in &batch {
        offsets.push(n);
        for stmt in &job.stmts {
            if n > 0 {
                sql.push_str(";\n");
            }
            sql.push_str(stmt);
            n += 1;
        }
    }

    crate::metrics::record_query();
    let mut response = match db.query(sql).await {
        Ok(r) => r,
        Err(e) => {
            debug!("coalesced batch of {} jobs failed: {e}", batch.len());
            // Every caller must be answered, or its future hangs forever.
            for job in batch {
                let _ = job.reply.send(empty_for(job.take));
            }
            return;
        }
    };

    // Per-statement failures live inside an otherwise-Ok response.
    let failed: HashMap<usize, _> = response.take_errors();

    for (job, offset) in batch.into_iter().zip(offsets) {
        let idx = offset + job.want;
        let value = if failed.contains_key(&idx) {
            empty_for(job.take)
        } else {
            match job.take {
                Take::Single => response
                    .take::<Option<serde_json::Value>>(idx)
                    .ok()
                    .flatten()
                    .unwrap_or(serde_json::Value::Null),
                Take::Many => serde_json::Value::Array(
                    response
                        .take::<Vec<serde_json::Value>>(idx)
                        .unwrap_or_default(),
                ),
            }
        };
        let _ = job.reply.send(value);
    }
}
