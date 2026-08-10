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
use tracing::{debug, error};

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
    /// Test-only: makes the next N flush attempts fail transiently.
    #[cfg(test)]
    pub(crate) fail_attempts: Arc<std::sync::atomic::AtomicUsize>,
}

impl Coalescer {
    pub(crate) fn new(db: Arc<Surreal<Any>>) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Job>();
        let fail_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fail_handle = Arc::clone(&fail_attempts);
        // `db` is already the run's one shared session (see main.rs) — every
        // clone below is a cheap `Arc::clone`, never `Surreal::clone()`,
        // which would open a new client session and risk a query racing
        // that new session's own (asynchronous) setup.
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
                let db = Arc::clone(&db);
                let fail = Arc::clone(&fail_handle);
                tokio::spawn(async move {
                    flush(&db, batch, &fail).await;
                    drop(permit);
                });
            }
        });
        Self {
            tx,
            #[cfg(test)]
            fail_attempts,
        }
    }

    /// Run `stmts` as part of a batch and return the result of statement
    /// `want`. Empty only if the statement still fails after `flush`'s retries.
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

/// Combine `batch`'s statements into one query string, returning the offset of
/// each job's first statement within it.
fn assemble(batch: &[Job]) -> (String, Vec<usize>) {
    let mut offsets = Vec::with_capacity(batch.len());
    let mut sql = String::new();
    let mut n = 0usize;
    for job in batch {
        offsets.push(n);
        for stmt in &job.stmts {
            if n > 0 {
                sql.push_str(";\n");
            }
            sql.push_str(stmt);
            n += 1;
        }
    }
    (sql, offsets)
}

/// Answer one job from `response`, taking the result of its wanted statement.
fn answer(response: &mut surrealdb::IndexedResults, job: Job, idx: usize) {
    let value = match job.take {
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
    };
    let _ = job.reply.send(value);
}

/// Runs one batch as a round trip, retrying failures instead of fabricating
/// results — callers treat the reply as data, so a fabricated empty on a
/// transient error silently loses or "unreports" a real match.
async fn flush(db: &Surreal<Any>, mut batch: Vec<Job>, fail_attempts: &std::sync::atomic::AtomicUsize) {
    use std::sync::atomic::Ordering;

    let mut strategy = crate::utils::backoff_strategy(100, std::time::Duration::from_secs(5), 8);

    loop {
        let (sql, offsets) = assemble(&batch);

        let inject = fail_attempts
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok();

        crate::metrics::record_query();
        let result = if inject {
            Err(surrealdb::Error::internal("injected test failure".to_string()))
        } else {
            db.query(&sql).await
        };

        let mut response = match result {
            Ok(r) => r,
            Err(e) => match strategy.next() {
                Some(delay) => {
                    debug!("coalesced batch of {} jobs failed, retrying: {e}", batch.len());
                    tokio::time::sleep(delay).await;
                    continue;
                }
                None => {
                    error!(
                        "coalesced batch of {} jobs failed after retries, \
                         answering empty: {e}",
                        batch.len()
                    );
                    // Every caller must be answered, or its future hangs forever.
                    for job in batch {
                        let _ = job.reply.send(empty_for(job.take));
                    }
                    return;
                }
            },
        };

        // Per-statement failures live inside an otherwise-Ok response. Answer
        // the jobs whose statements all succeeded; retry the rest as a new,
        // smaller batch (each job's statements are a self-contained unit).
        let failed: HashMap<usize, _> = response.take_errors();
        if failed.is_empty() {
            for (job, offset) in batch.into_iter().zip(offsets) {
                let idx = offset + job.want;
                answer(&mut response, job, idx);
            }
            return;
        }

        let mut retry = Vec::new();
        for (job, offset) in batch.into_iter().zip(offsets) {
            let job_failed = (offset..offset + job.stmts.len()).any(|i| failed.contains_key(&i));
            if job_failed {
                retry.push(job);
            } else {
                let idx = offset + job.want;
                answer(&mut response, job, idx);
            }
        }
        match strategy.next() {
            Some(delay) => {
                debug!(
                    "{} of a coalesced batch's statements failed, retrying \
                     {} affected jobs: {:?}",
                    failed.len(),
                    retry.len(),
                    failed.values().next()
                );
                tokio::time::sleep(delay).await;
                batch = retry;
            }
            None => {
                error!(
                    "{} coalesced jobs still failing after retries, answering \
                     empty: {:?}",
                    retry.len(),
                    failed.values().next()
                );
                for job in retry {
                    let _ = job.reply.send(empty_for(job.take));
                }
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::testutil::test_db;
    use std::sync::atomic::Ordering;

    /// A transient failure must be retried, not answered with a fabricated
    /// empty result — callers treat the reply as real data.
    #[tokio::test]
    async fn transient_flush_failure_is_retried_not_fabricated_as_empty() {
        let db = Arc::new(test_db().await);
        db.query("CREATE probe:1 SET v = 7").await.unwrap();

        let c = Coalescer::new(Arc::clone(&db));
        c.fail_attempts.store(1, Ordering::Relaxed);

        let v = c
            .query(
                vec!["RETURN (SELECT VALUE v FROM ONLY probe:1)".to_string()],
                0,
                Take::Single,
            )
            .await;
        assert_eq!(
            v,
            serde_json::json!(7),
            "a query whose first flush attempt failed transiently must still \
             return the real result, not a fabricated empty one"
        );
    }
}
