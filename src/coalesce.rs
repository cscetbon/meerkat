//! Query coalescing: batches concurrently-issued queries into one round trip.
//!
//! Measured on SurrealDB 3.0.5 (`kv-mem`): 2000 traversal checks one per round
//! trip take ~187ms; the same 2000 sent 250 at a time take ~32ms (~6x).
//! Concurrently-polled callers all enqueue and park before the batch is taken,
//! so no timer is needed; a batch of one behaves like a direct query.
//!
//! Batch dispatch overlaps with batch assembly: each `flush()` runs in its
//! own spawned task instead of being awaited inline, so the background loop
//! can start assembling and dispatching the next batch while the DB round
//! trip for the previous one is still in flight (each job's `reply` carries
//! its result back independently, so out-of-order completion is fine — see
//! module-level note in the code below on why cross-batch reordering is safe
//! for every current caller). A semaphore caps the number of concurrently
//! in-flight flushes so a slow DB can't let spawned tasks pile up unbounded.

use std::collections::HashMap;
use std::sync::Arc;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tracing::debug;

/// Upper bound on statements per round trip.
const MAX_BATCH: usize = 256;

/// Upper bound on concurrently in-flight `flush()` round trips. Bounds the
/// number of spawned flush tasks so a slow DB can't cause them to pile up
/// unboundedly while jobs keep arriving.
const MAX_INFLIGHT_FLUSHES: usize = 8;

/// How a statement's result should be taken: `Option<Value>` errors on a
/// multi-element array, `Vec<Value>` doesn't accept a bare object.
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
/// Cloning shares the same background batching task.
#[derive(Clone)]
pub(crate) struct Coalescer {
    tx: mpsc::UnboundedSender<Job>,
}

impl Coalescer {
    pub(crate) fn new(db: Surreal<Any>) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Job>();
        tokio::spawn(async move {
            // Bounds how many flush() round trips may be in flight at once;
            // acquiring a permit before spawning blocks batch assembly only
            // once that many are already outstanding.
            let inflight = Arc::new(Semaphore::new(MAX_INFLIGHT_FLUSHES));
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
                // Dispatch this batch without waiting for its round trip, so
                // the next batch can be assembled/dispatched concurrently.
                // Every current caller sends any write+dependent-read in a
                // single batch (see module doc), so flushes completing out
                // of order across calls never changes results.
                let Ok(permit) = inflight.clone().acquire_owned().await else {
                    break;
                };
                let db = db.clone();
                tokio::spawn(async move {
                    flush(&db, batch).await;
                    drop(permit);
                });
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
        let (reply, rx) = oneshot::channel();
        if self.tx.send(Job { stmts, want, take, reply }).is_err() {
            return empty_for(take);
        }
        rx.await.unwrap_or_else(|_| empty_for(take))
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
