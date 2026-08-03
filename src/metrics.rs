//! Round-trip instrumentation. `record_query()` is called immediately before
//! every `db.query(...)` so benchmarks can report a deterministic count that
//! does not depend on machine speed.

use std::sync::atomic::{AtomicU64, Ordering};

static QUERY_COUNT: AtomicU64 = AtomicU64::new(0);
static WRITE_COUNT: AtomicU64 = AtomicU64::new(0);

/// Record one SurrealDB round trip.
pub fn record_query() {
    QUERY_COUNT.fetch_add(1, Ordering::Relaxed);
}

/// Record one round trip that is a graph *write* (vertex upsert or edge
/// relate). Also counts toward `query_count()`; the split tells us how much
/// of the total the write path is responsible for.
pub fn record_write() {
    QUERY_COUNT.fetch_add(1, Ordering::Relaxed);
    WRITE_COUNT.fetch_add(1, Ordering::Relaxed);
}

/// Round trips attributable to the write path since the last `reset()`.
///
/// Only the benchmark and tests read the counters today; the recording side
/// (`record_query`/`record_write`) is always compiled in so instrumentation
/// cannot drift out of sync with the code it measures.
#[cfg(test)]
pub fn write_count() -> u64 {
    WRITE_COUNT.load(Ordering::Relaxed)
}

/// Total round trips since the last `reset()`.
#[cfg(test)]
pub fn query_count() -> u64 {
    QUERY_COUNT.load(Ordering::Relaxed)
}

/// Reset the counters. Intended for benchmark setup only.
#[cfg(test)]
pub fn reset() {
    QUERY_COUNT.store(0, Ordering::Relaxed);
    WRITE_COUNT.store(0, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_and_resets() {
        reset();
        assert_eq!(query_count(), 0);
        record_query();
        record_query();
        assert_eq!(query_count(), 2);
        reset();
        assert_eq!(query_count(), 0);
    }
}
