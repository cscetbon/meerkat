//! Round-trip instrumentation. `record_query()` is called immediately before
//! every `db.query(...)` so benchmarks can report a deterministic count that
//! does not depend on machine speed.

use std::sync::atomic::{AtomicU64, Ordering};

static QUERY_COUNT: AtomicU64 = AtomicU64::new(0);

/// Record one SurrealDB round trip.
pub fn record_query() {
    QUERY_COUNT.fetch_add(1, Ordering::Relaxed);
}

/// Total round trips since the last `reset()`.
pub fn query_count() -> u64 {
    QUERY_COUNT.load(Ordering::Relaxed)
}

/// Reset the counter. Intended for benchmark setup only.
pub fn reset() {
    QUERY_COUNT.store(0, Ordering::Relaxed);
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
