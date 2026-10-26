//! Executable record of the SurrealQL capabilities this codebase relies on.
//! Each test corresponds to an assumption in
//! docs/superpowers/specs/2026-08-03-surrealql-compilation-design.md §4.
//!
//! If one of these fails after a SurrealDB upgrade, the optimization built on
//! it must be revisited — do not delete the test.

use surrealdb::Surreal;
use surrealdb::engine::any::Any;

async fn db() -> Surreal<Any> {
    let db = surrealdb::engine::any::connect("mem://").await.unwrap();
    db.use_ns("test").use_db("test").await.unwrap();
    db
}

/// A1: multi-statement query results are indexable by statement position,
/// including for UPSERT and RELATE.
#[tokio::test]
async fn a1_multi_statement_take_by_index() {
    let db = db().await;
    let mut res = db
        .query(
            "UPSERT person:1 MERGE { name: 'a' };\
             UPSERT person:2 MERGE { name: 'b' };\
             RELATE person:1->knows:k1->person:2 CONTENT {};\
             RETURN 42",
        )
        .await
        .unwrap();

    let third: Option<serde_json::Value> = res.take(3).unwrap();
    assert_eq!(
        third.and_then(|v| v.as_i64()),
        Some(42),
        "A1: statement 3 of a 4-statement batch must be retrievable by index"
    );
}

/// A1b: a batch mixing UPSERT and RELATE with bound parameters returns each
/// statement's BEFORE state at its own index. This is the exact shape the
/// write-path batcher depends on.
#[tokio::test]
async fn a1b_batch_returns_before_state_per_index() {
    let db = db().await;
    // Seed person:1 so its UPSERT has a non-null BEFORE.
    db.query("UPSERT person:1 MERGE { name: 'old' }")
        .await
        .unwrap();

    let mut res = db
        .query(
            "UPSERT person:1 MERGE $c0 RETURN BEFORE;\
             UPSERT person:2 MERGE $c1 RETURN BEFORE;\
             RELATE person:1->knows:k1->person:2 CONTENT $c2 RETURN BEFORE",
        )
        .bind(("c0", serde_json::json!({ "name": "new" })))
        .bind(("c1", serde_json::json!({ "name": "fresh" })))
        .bind(("c2", serde_json::json!({ "weight": 1 })))
        .await
        .unwrap();

    let b0: Option<serde_json::Value> = res.take(0).unwrap();
    let b1: Option<serde_json::Value> = res.take(1).unwrap();
    let b2: Option<serde_json::Value> = res.take(2).unwrap();

    println!("A1b before-states: b0={b0:?} b1={b1:?} b2={b2:?}");
    assert!(
        b0.is_some(),
        "A1b: pre-existing person:1 must report a non-null BEFORE"
    );
    assert!(
        b1.is_none() || b1 == Some(serde_json::Value::Null),
        "A1b: brand-new person:2 must report a null/absent BEFORE"
    );
}

/// A2: `$before` is reachable from an UPSERT RETURN projection, enabling
/// write-time staleness computation instead of a follow-up round trip.
#[tokio::test]
async fn a2_before_in_return_projection() {
    let db = db().await;
    db.query("UPSERT thing:1 MERGE { n: 1 }").await.unwrap();

    let result = db
        .query("UPSERT thing:1 MERGE { n: 2 } RETURN { existed: $before != NONE }")
        .await;

    match result {
        Ok(mut res) => {
            let row: Result<Option<serde_json::Value>, _> = res.take(0);
            println!("A2 SUPPORTED: {row:?}");
        }
        Err(e) => {
            println!("A2 UNSUPPORTED: {e}");
        }
    }
    // Deliberately not asserted: this test records which branch we are on so
    // Task 8 can choose implementation vs fallback. See the printed output.
}

/// A3: a two-hop pattern with one endpoint bound resolves in a single
/// statement returning all bindings.
#[tokio::test]
async fn a3_single_statement_two_hop_join() {
    let db = db().await;
    db.query(
        "UPSERT person:p1 MERGE {}; UPSERT movie:m1 MERGE {}; UPSERT movie:m2 MERGE {};\
         RELATE person:p1->acted_in:a1->movie:m1 CONTENT {};\
         RELATE person:p1->directed:d1->movie:m1 CONTENT {};\
         RELATE person:p1->acted_in:a2->movie:m2 CONTENT {}",
    )
    .await
    .unwrap();

    // p acted in AND directed the same movie — should yield movie:m1 only.
    let mut res = db
        .query("RETURN array::intersect(person:p1->acted_in->movie, person:p1->directed->movie)")
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = res.take(0).unwrap();
    assert_eq!(
        rows.len(),
        1,
        "A3: exactly one movie both acted in and directed, got {rows:?}"
    );
}

/// A4: alternative edge types resolve in one traversal.
#[tokio::test]
async fn a4_alternative_edge_types() {
    let db = db().await;
    db.query(
        "UPSERT person:p1 MERGE {}; UPSERT movie:m1 MERGE {}; UPSERT movie:m2 MERGE {};\
         RELATE person:p1->rated:r1->movie:m1 CONTENT {};\
         RELATE person:p1->disliked:d1->movie:m2 CONTENT {}",
    )
    .await
    .unwrap();

    let mut res = db
        .query("RETURN array::union(person:p1->rated->movie, person:p1->disliked->movie)")
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = res.take(0).unwrap();
    assert_eq!(
        rows.len(),
        2,
        "A4: union across alternative edge types, got {rows:?}"
    );
}

/// A5: DEFINE INDEX on a filtered field is accepted and does not change results.
#[tokio::test]
async fn a5_define_index_on_filter_field() {
    let db = db().await;
    db.query("DEFINE INDEX idx_primary ON TABLE sensor FIELDS is_primary")
        .await
        .expect("A5: DEFINE INDEX must be accepted");
    db.query(
        "UPSERT sensor:1 MERGE { is_primary: true }; UPSERT sensor:2 MERGE { is_primary: false }",
    )
    .await
    .unwrap();

    let mut res = db
        .query("SELECT id FROM sensor WHERE is_primary = true")
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = res.take(0).unwrap();
    assert_eq!(rows.len(), 1, "A5: indexed filter returns the same result");
}

/// A6: "does this record pass a filter" is answered by
/// `SELECT id FROM <record> WHERE ...` (`record_filter_query` in
/// `evaluation.rs`), including false for a missing record. The older
/// `<record>[WHERE ...]` idiom is unusable since SurrealDB 3.3: applied to a
/// single record it yields NONE whether or not the record passes.
#[tokio::test]
async fn a6_record_filter_via_select() {
    let db = db().await;
    db.query("UPSERT person:1 MERGE { is_minor: true }; UPSERT person:2 MERGE { is_minor: false }")
        .await
        .unwrap();

    let mut res = db
        .query(
            "RETURN array::len(SELECT id FROM person:1 WHERE is_minor = true) > 0;\
             RETURN array::len(SELECT id FROM person:2 WHERE is_minor = true) > 0;\
             RETURN array::len(SELECT id FROM person:3 WHERE is_minor = true) > 0",
        )
        .await
        .unwrap();
    let passes: Option<bool> = res.take(0).unwrap();
    let fails: Option<bool> = res.take(1).unwrap();
    let missing: Option<bool> = res.take(2).unwrap();
    assert_eq!(
        (passes, fails, missing),
        (Some(true), Some(false), Some(false)),
        "A6: record filter check"
    );
}
