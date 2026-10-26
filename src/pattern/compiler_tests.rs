use super::compiler::{PatternCompiler, TriggerContext};
use super::matching::types::Direction;
use crate::utils::testutil::test_db;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;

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

    // Timestamp fields on input edge tables
    assert!(
        statements
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE created_at ON TABLE acted_in")),
        "Missing created_at on acted_in"
    );
    assert!(
        statements
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE updated_at ON TABLE acted_in")),
        "Missing updated_at on acted_in"
    );
    assert!(
        statements
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE created_at ON TABLE directed")),
        "Missing created_at on directed"
    );
    assert!(
        statements
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE updated_at ON TABLE directed")),
        "Missing updated_at on directed"
    );
    // Timestamp fields on action edge table
    assert!(
        statements
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE created_at ON TABLE acted_and_directed")),
        "Missing created_at on acted_and_directed"
    );
    assert!(
        statements
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE updated_at ON TABLE acted_and_directed")),
        "Missing updated_at on acted_and_directed"
    );
    assert!(!statements.iter().any(|s| s.contains("DEFINE INDEX")));

    println!("Generated statements:");
    for s in &statements {
        println!("---\n{}\n", s);
    }
}

async fn count_results(db: &Surreal<Any>, table: &str) -> usize {
    let Ok(mut result) = db
        .query(format!("SELECT count() as c FROM {table} GROUP ALL"))
        .await
    else {
        return 0;
    };
    let row: Option<serde_json::Value> = result.take(0).unwrap_or(None);
    row.and_then(|v| v["c"].as_u64()).unwrap_or(0) as usize
}

#[tokio::test]
async fn test_output_fields_stored_on_match() {
    let db = test_db().await;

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

    compiler.catch_up(&db).await.unwrap();

    let exprs = compiler.output_select_expr();
    assert_eq!(
        exprs,
        vec![
            "<string>movieId as movieId",
            "movie",
            "<string>personId as personId",
            "actor"
        ]
    );

    assert_eq!(count_results(&db, "acted_and_directed").await, 1);

    let mut result = db
        .query("SELECT movie, actor FROM acted_and_directed")
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = result.take(0).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["movie"], "Unforgiven");
    assert_eq!(rows[0]["actor"], "Clint Eastwood");
}

#[tokio::test]
async fn test_end_to_end_pattern_matching() {
    let db = test_db().await;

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

    // Partial pattern — no match yet
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 0);

    // Complete pattern — match found
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);
}

#[tokio::test]
async fn test_reverse_insertion_order() {
    let db = test_db().await;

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

    // Insert directed FIRST, then acted_in — order doesn't matter for catch_up
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);
}

#[tokio::test]
async fn test_no_false_positive() {
    let db = test_db().await;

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

    // Person 1 acted, Person 2 directed — different people, no match
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->directed->movie:1")
        .await
        .unwrap();
    // Person 1 directed different movie — no match
    db.query("RELATE person:1->directed->movie:2")
        .await
        .unwrap();

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "No valid pattern should match"
    );
}

#[tokio::test]
async fn test_multiple_matches() {
    let db = test_db().await;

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

    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->acted_in->movie:2")
        .await
        .unwrap();
    db.query("RELATE person:2->directed->movie:2")
        .await
        .unwrap();

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        2,
        "Should have two matches"
    );
}

#[tokio::test]
async fn test_with_reverse_arrow_syntax() {
    let db = test_db().await;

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

    db.query("RELATE movie:1<-acted_in<-person:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE movie:2<-acted_in<-person:2")
        .await
        .unwrap();
    db.query("RELATE person:2->directed->movie:2")
        .await
        .unwrap();

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        2,
        "Both pairs should match"
    );
}

#[tokio::test]
async fn test_with_complex_edge_ids() {
    let db = test_db().await;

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
    db.query("CREATE person:190, movie:1, movie:2")
        .await
        .unwrap();

    db.query("RELATE person:190->directed:[person:190, movie:1]->movie:1")
        .await
        .unwrap();
    db.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190")
        .await
        .unwrap();
    db.query("RELATE person:190->directed:[person:190, movie:2]->movie:2")
        .await
        .unwrap();
    db.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190")
        .await
        .unwrap();

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        2,
        "Should have two matches"
    );
}

#[tokio::test]
async fn test_real_data_interleaved() {
    let db = test_db().await;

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

    db.query("RELATE person:190->directed:[person:190, movie:1]->movie:1")
        .await
        .unwrap();
    db.query("RELATE movie:1<-acted_in:[movie:1, person:190]<-person:190")
        .await
        .unwrap();
    db.query("RELATE person:190->directed:[person:190, movie:2]->movie:2")
        .await
        .unwrap();
    db.query("RELATE movie:1<-acted_in:[movie:1, person:500]<-person:500")
        .await
        .unwrap();
    db.query("RELATE movie:2<-acted_in:[movie:2, person:190]<-person:190")
        .await
        .unwrap();

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        2,
        "Should have two matches"
    );
}

#[tokio::test]
async fn test_concurrent_edge_creation() {
    let db = test_db().await;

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

    let db2 = db.clone();
    let acting_task = tokio::spawn(async move {
        db2.query("RELATE movie:1<-acted_in<-person:190")
            .await
            .unwrap();
        db2.query("RELATE movie:1<-acted_in<-person:500")
            .await
            .unwrap();
        db2.query("RELATE movie:2<-acted_in<-person:190")
            .await
            .unwrap();
    });

    let db3 = db.clone();
    let directing_task = tokio::spawn(async move {
        db3.query("RELATE person:190->directed->movie:1")
            .await
            .unwrap();
        db3.query("RELATE person:190->directed->movie:2")
            .await
            .unwrap();
    });

    acting_task.await.unwrap();
    directing_task.await.unwrap();

    let c_before = count_results(&db, "acted_and_directed").await;
    println!("Before catch-up: {c_before} matches");

    compiler.catch_up(&db).await.unwrap();

    let c_after = count_results(&db, "acted_and_directed").await;
    assert_eq!(c_after, 2, "Catch-up should find all matches");
}

#[tokio::test]
async fn test_three_edge_pattern() {
    let db = test_db().await;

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
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("CREATE movie:2 SET title = 'Gran Torino'")
        .await
        .unwrap();
    db.query("CREATE person:1 SET name = 'Clint Eastwood'")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Morgan Freeman'")
        .await
        .unwrap();

    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->acted_in->movie:1")
        .await
        .unwrap();

    assert_eq!(count_results(&db, "acted_and_directed").await, 0);

    db.query("RELATE user:1->has_rated->movie:1").await.unwrap();
    compiler.catch_up(&db).await.unwrap();

    let c = count_results(&db, "acted_and_directed").await;
    assert_eq!(c, 1, "Only person:1 acted AND directed movie:1");

    let mut r = db
        .query("SELECT movie, person FROM acted_and_directed")
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = r.take(0).unwrap();
    assert_eq!(rows[0]["movie"], "Unforgiven");
    assert_eq!(rows[0]["person"], "Clint Eastwood");
}

#[tokio::test]
async fn test_three_edge_no_false_positive() {
    let db = test_db().await;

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
    db.query("CREATE person:1 SET name = 'Actor'")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Director'")
        .await
        .unwrap();

    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE user:1->has_rated->movie:1").await.unwrap();

    compiler.catch_up(&db).await.unwrap();

    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "Different person for acted_in vs directed should not match"
    );
}

#[tokio::test]
async fn test_no_duplicate_on_retrigger() {
    let db = test_db().await;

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

    db.query("CREATE person:1 SET name = 'Clint'")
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

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "Catch-up should be idempotent"
    );

    db.query("RELATE person:1->acted_in->movie:1 SET role = 'updated'")
        .await
        .unwrap();
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "Update should not create duplicate"
    );
}

/// With checkpoint-based catch_up, deleting action edges and calling catch_up
/// does NOT recreate them — source edges are below the checkpoint.
/// Action edges are semantic outputs, not dedup tokens.
#[tokio::test]
async fn test_recreate_after_delete() {
    let db = test_db().await;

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

    db.query("CREATE person:1 SET name = 'Clint'")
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

    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);

    db.query("DELETE acted_and_directed").await.unwrap();
    let after_delete = count_results(&db, "acted_and_directed").await;
    println!("After DELETE: {after_delete}");
    assert_eq!(after_delete, 0);

    // With checkpoint-based catch_up, source edges are below the checkpoint
    // so the action edge is NOT recreated — this is the intended behaviour.
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "Checkpoint prevents reprocessing — action edge not recreated"
    );
}

#[tokio::test]
async fn test_pattern_without_actions() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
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

    let results = compiler.query_results(&db).await.unwrap();
    assert_eq!(
        results.len(),
        1,
        "Should detect the match without any actions"
    );
    assert_eq!(results[0]["movie"], "Unforgiven");
    assert_eq!(results[0]["actor"], "Clint Eastwood");
}

#[tokio::test]
async fn test_pattern_without_actions_multiple_matches() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint Eastwood'")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Ben Affleck'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("CREATE movie:2 SET title = 'Argo'").await.unwrap();

    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->acted_in->movie:2")
        .await
        .unwrap();
    db.query("RELATE person:2->directed->movie:2")
        .await
        .unwrap();

    let results = compiler.query_results(&db).await.unwrap();
    assert_eq!(results.len(), 2);
    let actors: Vec<&str> = results
        .iter()
        .map(|r| r["actor"].as_str().unwrap())
        .collect();
    assert!(actors.contains(&"Clint Eastwood"));
    assert!(actors.contains(&"Ben Affleck"));
}

#[tokio::test]
async fn test_pattern_without_actions_no_false_positive() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1, person:2, movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->directed->movie:1")
        .await
        .unwrap();

    let results = compiler.query_results(&db).await.unwrap();
    assert_eq!(results.len(), 0, "Different people should not match");
}

#[tokio::test]
async fn test_pattern_with_multiple_actions() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                    + m->has_actor_director->p
                / -> m.title as movie, p.name as actor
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

    compiler.catch_up(&db).await.unwrap();

    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "First action table should have a match"
    );
    assert_eq!(
        count_results(&db, "has_actor_director").await,
        1,
        "Second action table should have a match"
    );

    let results = compiler.query_results(&db).await.unwrap();
    assert_eq!(
        results.len(),
        2,
        "query_results should return from both action tables"
    );
}

#[tokio::test]
async fn test_check_edge_per_edge_matching() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();

    // Per-edge check: directed doesn't exist yet, no match
    compiler
        .check_edge(
            &db,
            "acted_in",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 0);

    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();

    // Per-edge check: now both exist, should match
    compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);
}

/// After a successful catch_up advances the checkpoint, a subsequent
/// catch_up with the same data finds nothing above the checkpoint and
/// produces no new matches.
#[tokio::test]
async fn test_checkpoint_prevents_cross_run_reprocessing() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();

    // First catch_up: processes everything, advances checkpoint
    let results1 = compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "First catch_up should create the action edge"
    );
    assert!(
        !results1.is_empty(),
        "First catch_up should return match results"
    );

    // Verify checkpoint record exists
    let cp: Option<serde_json::Value> = db
        .query(format!(
            "SELECT ts FROM _checkpoint:p_{}",
            compiler.pattern_hash
        ))
        .await
        .unwrap()
        .take(0)
        .unwrap_or(None);
    assert!(
        cp.is_some(),
        "Checkpoint record should exist after first catch_up"
    );

    // Second catch_up with no new data
    let results2 = compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "No duplicate action edges after second catch_up"
    );
    assert!(
        results2.is_empty(),
        "Second catch_up should return empty (nothing above checkpoint)"
    );
}

/// A new pattern (no existing checkpoint) sweeps all historical
/// data and reports exactly the matches present in the graph, using the
/// completing piece check to avoid duplicates.
#[tokio::test]
async fn test_new_pattern_full_historical_sweep() {
    let db = test_db().await;

    // Create data BEFORE the pattern compiler exists
    // Use a temporary compiler just to set up timestamp fields
    let setup = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();
    setup.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Ben'").await.unwrap();
    db.query("CREATE movie:2 SET title = 'Argo'").await.unwrap();

    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    db.query("RELATE person:2->acted_in->movie:2")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    db.query("RELATE person:2->directed->movie:2")
        .await
        .unwrap();

    // Create a fresh compiler with no prior checkpoint
    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();
    // DDL already executed by setup compiler, but re-execute to be safe
    compiler.execute(&db).await.unwrap();

    let results = compiler.catch_up(&db).await.unwrap();

    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        2,
        "Full historical sweep should find exactly 2 matches"
    );
    assert_eq!(
        results.len(),
        2,
        "catch_up should return exactly 2 match results (no duplicates)"
    );
}

#[tokio::test]
async fn test_check_edge_three_edge_pattern() {
    let db = test_db().await;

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
    db.query("CREATE person:1 SET name = 'A'").await.unwrap();
    db.query("CREATE person:2 SET name = 'B'").await.unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:2->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE user:1->has_rated->movie:1").await.unwrap();

    // Per-edge check on has_rated — only person:1 acted AND directed
    compiler
        .check_edge(
            &db,
            "has_rated",
            "user:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);
}

/// Calling catch_up twice with the same data must not double-report.
#[tokio::test]
async fn test_no_double_report_same_run() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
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

    // First catch_up: should create 1 action edge
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);

    // Second catch_up with same data: should NOT duplicate
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "catch_up called twice must not double-report"
    );
}

/// For a two-edge pattern, only the second-arriving edge triggers
/// a report via check_edge; the first-arriving edge finds the other
/// missing (created_at constraint) and does not trigger.
#[tokio::test]
async fn test_completing_piece_only_last_edge_reports() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();

    // Insert acted_in first (T₁)
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    // Small delay to guarantee distinct nanosecond timestamps
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    // Insert directed second (T₂ > T₁)
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();

    // check_edge for acted_in (arrived first):
    // remaining = directed, but directed.created_at > acted_in.created_at
    // → directed NOT present before T₁ → acted_in is NOT the completing piece → 0 matches
    let r1 = compiler
        .check_edge(
            &db,
            "acted_in",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(
        r1.len(),
        0,
        "First-arriving edge should NOT be the completing piece"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "No action edge should be created by the first edge"
    );

    // check_edge for directed (arrived second):
    // remaining = acted_in, and acted_in.created_at < directed.created_at
    // → acted_in IS present before T₂ → directed IS the completing piece → 1 match
    let r2 = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(
        r2.len(),
        1,
        "Last-arriving edge SHOULD be the completing piece"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "Exactly one action edge should be created"
    );
}

/// Updating an edge property that does not change whether the edge
/// passes its filter is treated as STALE and does not produce a duplicate.
#[tokio::test]
async fn test_edge_update_staleness() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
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

    // Initial match via catch_up
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);

    // Simulate an update to directed edge (non-filter field change).
    // before_state = Some(old) where old record already existed → STALE
    // (no edge filter on directed, so any existing edge is STALE)
    let old_record = serde_json::json!({
        "in": "person:1",
        "out": "movie:1"
    });

    let results = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger {
                before_state: Some(old_record),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        0,
        "Update to existing edge without filter should be STALE"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "No duplicate action edge should be created"
    );
}

/// check_edge should work for patterns without actions,
/// returning match output instead of an empty vec.
#[tokio::test]
async fn test_pattern_without_actions_check_edge() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    // Small delay to guarantee distinct timestamps
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();

    // check_edge should return results for patterns without actions
    // (the actions.is_empty() guard was removed in )
    let results = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert!(
        !results.is_empty(),
        "check_edge should return results for patterns without actions"
    );
    assert_eq!(results[0]["movie"], "Unforgiven");
    assert_eq!(results[0]["actor"], "Clint");
}

/// When a vertex change triggers re-evaluation, connected edges
/// are found using traversals and the full pattern is re-checked.
#[tokio::test]
async fn test_vertex_trigger_connected_edges() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person[WHERE is_active = true]->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create with is_active = false (filter not passed)
    db.query("CREATE person:1 SET name = 'Clint', is_active = false")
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

    // catch_up should find no matches (vertex filter not passed)
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "No match when vertex filter not passed"
    );

    // Update vertex to pass the filter
    db.query("UPDATE person:1 SET is_active = true")
        .await
        .unwrap();

    // Simulate vertex trigger with old state that did NOT pass the filter
    let old_state = serde_json::json!({
        "name": "Clint",
        "is_active": false
    });
    let results = compiler
        .check_vertex(&db, "person:1", Some(old_state))
        .await
        .unwrap();

    assert!(
        !results.is_empty(),
        "Vertex trigger should produce matches after vertex update"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "Action edge should be created after vertex trigger"
    );
}

// ======================================================================
// Phase 2: Pattern Simplification tests
// ======================================================================

/// Vertex-only line merged into edge pattern via normalization.
/// `m:movie[WHERE budget >= 1000]` defines alias `m` with a filter;
/// `m<-acted_in<-p:person` is a bare edge referencing `m`.
/// After normalization the edge pattern should have v1_table="movie",
/// v1_alias="m", and v1_filter="budget >= 1000".
#[test]
fn test_vertex_only_merged_into_edge_pattern() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie[WHERE budget >= 1000]
                    m<-acted_in<-p:person
                    + p->starred_in_big_movie->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .expect("Should parse with vertex-only + bare edge");

    // The vertex-only line should be merged — no standalone vertex patterns
    assert!(
        compiler.vertex_patterns.is_empty(),
        "Vertex-only line should be merged into the edge pattern, not standalone"
    );

    // Edge pattern should have the merged info
    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("m"));
    assert_eq!(ep.v1_table, "movie");
    assert_eq!(ep.v1_filter.as_deref(), Some("budget >= 1000"));
    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v2_table, "person");
    assert_eq!(ep.edge, "acted_in");
}

/// Two vertex-only lines merged into a bare edge that references both.
/// `m:movie[WHERE budget >= 1000]` and `p:person` define aliases;
/// `m<-acted_in<-p` is a bare edge referencing both.
#[test]
fn test_two_vertex_only_lines_merged_into_bare_edge() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie[WHERE budget >= 1000]
                    p:person
                    m<-acted_in<-p
                    + p->starred_in_big_movie->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .expect("Should parse with two vertex-only + bare edge");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Both vertex-only lines should be merged"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];
    // Direction is Left (<-), so v1=m (left side), v2=p (right side)
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("m"));
    assert_eq!(ep.v1_table, "movie");
    assert_eq!(ep.v1_filter.as_deref(), Some("budget >= 1000"));
    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v2_table, "person");
    assert_eq!(ep.v2_filter, None);
}

/// Vertex-only line with explicit alias on edge should merge filter.
/// `p:person[WHERE is_active = true]` defines alias `p` with a filter;
/// `m:movie<-acted_in<-p:person` already has `p:person` explicitly.
/// The filter from the vertex-only line should be merged into v2_filter.
#[test]
fn test_vertex_only_merges_filter_into_explicit_alias() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_active = true]
                    m:movie<-acted_in<-p:person
                / -> m.title as movie, p.name as actor
            "#,
    )
    .expect("Should parse");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Vertex-only should merge via alias match"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];
    // v2 is `p:person` — the filter should be merged from vertex-only line
    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v2_table, "person");
    assert_eq!(ep.v2_filter.as_deref(), Some("is_active = true"));
}

/// Standalone vertex-only pattern (alias not referenced by any edge).
/// Should remain as a standalone vertex pattern.
#[test]
fn test_standalone_vertex_only_pattern() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .expect("Should parse standalone vertex-only pattern");

    assert!(
        compiler.edge_patterns.is_empty(),
        "No edge patterns for vertex-only pattern"
    );
    assert_eq!(compiler.vertex_patterns.len(), 1);
    assert_eq!(compiler.vertex_patterns[0].alias, "p");
    assert_eq!(compiler.vertex_patterns[0].table, "person");
    assert_eq!(
        compiler.vertex_patterns[0].filter.as_deref(),
        Some("is_minor = true")
    );
}

/// Standalone vertex-only pattern without filter.
#[test]
fn test_standalone_vertex_only_no_filter() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person
                / -> p.name as name
            "#,
    )
    .expect("Should parse standalone vertex-only without filter");

    assert!(compiler.edge_patterns.is_empty());
    assert_eq!(compiler.vertex_patterns.len(), 1);
    assert_eq!(compiler.vertex_patterns[0].alias, "p");
    assert_eq!(compiler.vertex_patterns[0].table, "person");
    assert_eq!(compiler.vertex_patterns[0].filter, None);
}

/// Mixed: one vertex-only merged, one standalone.
#[test]
fn test_mixed_merged_and_standalone_vertex_only() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie[WHERE budget >= 1000]
                    a:award[WHERE category = "Best Picture"]
                    m<-acted_in<-p:person
                    + p->starred_in_big_movie->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .expect("Should parse mixed vertex-only patterns");

    // `m` is referenced by the bare edge → merged
    // `a` is not referenced by any edge → standalone
    assert_eq!(compiler.vertex_patterns.len(), 1);
    assert_eq!(compiler.vertex_patterns[0].alias, "a");
    assert_eq!(compiler.vertex_patterns[0].table, "award");
    assert_eq!(
        compiler.vertex_patterns[0].filter.as_deref(),
        Some("category = \"Best Picture\"")
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("m"));
    assert_eq!(ep.v1_table, "movie");
    assert_eq!(ep.v1_filter.as_deref(), Some("budget >= 1000"));
}

/// Bare edge with forward arrows referencing vertex-only aliases.
#[test]
fn test_bare_edge_forward_direction() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_active = true]
                    m:movie
                    p->directed->m
                / -> m.title as movie, p.name as director
            "#,
    )
    .expect("Should parse bare edge with forward arrows");

    assert!(compiler.vertex_patterns.is_empty());
    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v1_table, "person");
    assert_eq!(ep.v1_filter.as_deref(), Some("is_active = true"));
    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("m"));
    assert_eq!(ep.v2_table, "movie");
    assert_eq!(ep.direction, Direction::Right);
}

/// compile() emits timestamp fields for standalone vertex-only tables.
#[test]
fn test_compile_emits_timestamps_for_vertex_only_tables() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .expect("Should parse");

    let stmts = compiler.compile();
    assert!(
        stmts
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE created_at ON TABLE person")),
        "Missing created_at for standalone vertex table"
    );
    assert!(
        stmts
            .iter()
            .any(|s| s.contains("DEFINE FIELD OVERWRITE updated_at ON TABLE person")),
        "Missing updated_at for standalone vertex table"
    );
}

// ======================================================================
// Phase 2 (extended): Additional normalization / optimization tests
// ======================================================================

/// Two vertex-only lines BOTH with filters merged into a single bare edge.
/// This is the canonical "optimization" example:
///   p1:person[WHERE age IN 18..30]
///   p2:person[WHERE age >= 60]
///   p1->married->p2
/// should produce a single edge pattern with both filters attached.
#[test]
fn test_two_vertex_only_both_filters_merged_forward() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p1:person[WHERE age IN 18..30]
                    p2:person[WHERE age >= 60]
                    p1->married->p2
                / -> p1.name as young, p2.name as old
            "#,
    )
    .expect("Should parse two filtered vertex-only lines + bare edge");

    // Both vertex-only lines should be merged — none standalone
    assert!(
        compiler.vertex_patterns.is_empty(),
        "Both vertex-only lines should be merged into the edge pattern"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];

    // v1 = p1:person with filter
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("p1"));
    assert_eq!(ep.v1_table, "person");
    assert_eq!(ep.v1_filter.as_deref(), Some("age IN 18..30"));

    // v2 = p2:person with filter
    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("p2"));
    assert_eq!(ep.v2_table, "person");
    assert_eq!(ep.v2_filter.as_deref(), Some("age >= 60"));

    // Edge and direction
    assert_eq!(ep.edge, "married");
    assert_eq!(ep.direction, Direction::Right);
}

/// Same alias referenced by multiple edge patterns — the vertex-only
/// filter should be merged into ALL edges that reference that alias.
#[test]
fn test_vertex_only_filter_merged_into_multiple_edges() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_active = true]
                    p->acted_in->m:movie
                    p->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .expect("Should parse vertex-only merged into multiple edges");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Vertex-only line `p` should be consumed by the edge patterns"
    );

    assert_eq!(compiler.edge_patterns.len(), 2);

    // Both edge patterns should carry the filter from the vertex-only line
    for (i, ep) in compiler.edge_patterns.iter().enumerate() {
        assert_eq!(
            ep.v1_alias_info.alias.as_deref(),
            Some("p"),
            "Edge pattern {i} should have v1 alias 'p'"
        );
        assert_eq!(ep.v1_table, "person", "Edge pattern {i} v1 table");
        assert_eq!(
            ep.v1_filter.as_deref(),
            Some("is_active = true"),
            "Edge pattern {i} should have the merged vertex filter on v1"
        );
    }
}

/// Edge line already has its own filter on a vertex — the vertex-only
/// filter should NOT override it (edge filter takes priority).
#[test]
fn test_edge_filter_takes_priority_over_vertex_only_filter() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE age > 50]
                    p:person[WHERE age > 21]->drinks->b:beverage
                / -> p.name as drinker
            "#,
    )
    .expect("Should parse without error");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Vertex-only should be consumed (alias matched)"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];

    // The edge line already has `p:person[WHERE age > 21]` — that should win.
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v1_table, "person");
    assert_eq!(
        ep.v1_filter.as_deref(),
        Some("age > 21"),
        "Edge's own filter should take priority over vertex-only filter"
    );
}

/// Same table, different aliases, different filters — each alias gets
/// its own filter merged independently.
#[test]
fn test_same_table_different_aliases_different_filters() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    young:person[WHERE age < 30]
                    old:person[WHERE age >= 65]
                    young->mentors->old
                / -> young.name as mentor, old.name as mentee
            "#,
    )
    .expect("Should parse same-table different-alias pattern");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Both aliases should be merged"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];

    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("young"));
    assert_eq!(ep.v1_table, "person");
    assert_eq!(ep.v1_filter.as_deref(), Some("age < 30"));

    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("old"));
    assert_eq!(ep.v2_table, "person");
    assert_eq!(ep.v2_filter.as_deref(), Some("age >= 65"));

    assert_eq!(ep.edge, "mentors");
    assert_eq!(ep.direction, Direction::Right);
}

/// Two vertex-only lines both with filters, backward direction.
/// Ensures merge works symmetrically for `<-` edges.
#[test]
fn test_two_vertex_only_both_filters_merged_backward() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie[WHERE budget >= 1000000]
                    p:person[WHERE is_active = true]
                    m<-directed<-p
                / -> m.title as movie, p.name as director
            "#,
    )
    .expect("Should parse backward bare edge with two filtered vertex-only lines");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Both vertex-only lines should merge into the bare edge"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];

    // For `<-` direction: v1 = left side (m), v2 = right side (p)
    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("m"));
    assert_eq!(ep.v1_table, "movie");
    assert_eq!(ep.v1_filter.as_deref(), Some("budget >= 1000000"));

    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v2_table, "person");
    assert_eq!(ep.v2_filter.as_deref(), Some("is_active = true"));

    assert_eq!(ep.direction, Direction::Left);
}

/// Vertex-only alias merged into v2 side of an edge that already
/// specifies v1 inline. Ensures v2 bare-reference resolution works.
#[test]
fn test_vertex_only_merged_into_v2_of_inline_edge() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    t:team[WHERE active = true]
                    p:person->member_of->t
                / -> p.name as member, t.name as team
            "#,
    )
    .expect("Should parse vertex-only merged into v2");

    assert!(
        compiler.vertex_patterns.is_empty(),
        "Vertex-only `t` should be merged into v2"
    );

    assert_eq!(compiler.edge_patterns.len(), 1);
    let ep = &compiler.edge_patterns[0];

    assert_eq!(ep.v1_alias_info.alias.as_deref(), Some("p"));
    assert_eq!(ep.v1_table, "person");
    assert_eq!(ep.v1_filter, None);

    assert_eq!(ep.v2_alias_info.alias.as_deref(), Some("t"));
    assert_eq!(ep.v2_table, "team");
    assert_eq!(ep.v2_filter.as_deref(), Some("active = true"));
}

// ======================================================================
// Phase 4.4: Standalone vertex-only pattern matching tests
// ======================================================================

/// Standalone vertex-only pattern: check_vertex detects create.
#[tokio::test]
async fn test_vertex_only_pattern_check_vertex_create() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create a person that passes the filter
    db.query("CREATE person:1 SET name = 'Alice', is_minor = true")
        .await
        .unwrap();

    // check_vertex with before_state=None (create) → should match
    let results = compiler.check_vertex(&db, "person:1", None).await.unwrap();
    assert_eq!(results.len(), 1, "Should match on create");
    assert_eq!(results[0]["name"], "Alice");
}

/// Standalone vertex-only pattern: check_vertex skips when filter not passed.
#[tokio::test]
async fn test_vertex_only_pattern_check_vertex_filter_fail() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create a person that does NOT pass the filter
    db.query("CREATE person:2 SET name = 'Bob', is_minor = false")
        .await
        .unwrap();

    let results = compiler.check_vertex(&db, "person:2", None).await.unwrap();
    assert_eq!(
        results.len(),
        0,
        "Should not match when vertex fails filter"
    );
}

/// Standalone vertex-only pattern: staleness check on update.
#[tokio::test]
async fn test_vertex_only_pattern_staleness() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Alice', is_minor = true")
        .await
        .unwrap();

    // Simulate update where old state ALREADY passed the filter → STALE
    let old_state = serde_json::json!({
        "name": "Alice",
        "is_minor": true
    });
    let results = compiler
        .check_vertex(&db, "person:1", Some(old_state))
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        0,
        "Should be STALE when old state already passed filter"
    );

    // Simulate update where old state did NOT pass → NEW
    let old_state_not_minor = serde_json::json!({
        "name": "Alice",
        "is_minor": false
    });
    let results = compiler
        .check_vertex(&db, "person:1", Some(old_state_not_minor))
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        1,
        "Should match when old state did not pass filter but new does"
    );
    assert_eq!(results[0]["name"], "Alice");
}

/// Standalone vertex-only pattern without filter:
/// creates are NEW, updates are STALE (vertex already existed).
#[tokio::test]
async fn test_vertex_only_pattern_no_filter_staleness() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Alice'")
        .await
        .unwrap();

    // Create (before_state=None) → NEW
    let results = compiler.check_vertex(&db, "person:1", None).await.unwrap();
    assert_eq!(
        results.len(),
        1,
        "Create should match for no-filter pattern"
    );
    assert_eq!(results[0]["name"], "Alice");

    // Update (before_state=Some) with no filter → STALE
    let old = serde_json::json!({"name": "Alice"});
    let results = compiler
        .check_vertex(&db, "person:1", Some(old))
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        0,
        "Update to existing vertex (no filter) should be STALE"
    );
}

/// + b — catch_up sweeps standalone vertex-only patterns.
#[tokio::test]
async fn test_vertex_only_pattern_catch_up() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create vertices — one passes filter, one does not
    db.query("CREATE person:1 SET name = 'Alice', is_minor = true")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Bob', is_minor = false")
        .await
        .unwrap();

    let results = compiler.catch_up(&db).await.unwrap();
    assert_eq!(results.len(), 1, "Only person:1 should match filter");
    assert_eq!(results[0]["name"], "Alice");

    // Second catch_up should return nothing (checkpoint advanced)
    let results2 = compiler.catch_up(&db).await.unwrap();
    assert_eq!(results2.len(), 0, "Second catch_up should find nothing new");
}

/// query_results for standalone vertex-only patterns.
#[tokio::test]
async fn test_vertex_only_pattern_query_results() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Alice', is_minor = true")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Bob', is_minor = true")
        .await
        .unwrap();
    db.query("CREATE person:3 SET name = 'Carol', is_minor = false")
        .await
        .unwrap();

    let results = compiler.query_results(&db).await.unwrap();
    assert_eq!(
        results.len(),
        2,
        "query_results should return 2 matching vertices"
    );

    let names: Vec<&str> = results.iter().filter_map(|r| r["name"].as_str()).collect();
    assert!(names.contains(&"Alice"));
    assert!(names.contains(&"Bob"));
}

/// + End-to-end: bare edge with vertex-only filter, then matching.
#[tokio::test]
async fn test_bare_edge_with_vertex_filter_end_to_end() {
    let db = test_db().await;

    // Use vertex-only line to define filter, bare edge references alias
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_active = true]
                    m:movie
                    m<-acted_in<-p
                    p->directed->m
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create data
    db.query("CREATE person:1 SET name = 'Clint', is_active = true")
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

    let results = compiler.catch_up(&db).await.unwrap();
    assert!(
        !results.is_empty(),
        "Pattern with bare edges + vertex filter should match"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "Action edge should be created"
    );
}

/// Bare edge with vertex filter: no match when filter fails.
#[tokio::test]
async fn test_bare_edge_with_vertex_filter_no_match() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_active = true]
                    m:movie
                    m<-acted_in<-p
                    p->directed->m
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Person does NOT pass the filter
    db.query("CREATE person:1 SET name = 'Clint', is_active = false")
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

    let results = compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        results.len(),
        0,
        "No match when vertex filter is not passed"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "No action edge when filter fails"
    );
}

/// check_vertex on wrong table should produce no results.
#[tokio::test]
async fn test_vertex_only_pattern_wrong_table() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person[WHERE is_minor = true]
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();

    // Trigger check_vertex on a movie — should not match person pattern
    let results = compiler.check_vertex(&db, "movie:1", None).await.unwrap();
    assert_eq!(
        results.len(),
        0,
        "check_vertex on wrong table should not match"
    );
}

/// b — catch_up for standalone vertex-only without filter sweeps all new vertices.
#[tokio::test]
async fn test_vertex_only_no_filter_catch_up() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person
                / -> p.name as name
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Alice'")
        .await
        .unwrap();
    db.query("CREATE person:2 SET name = 'Bob'").await.unwrap();

    let results = compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        results.len(),
        2,
        "catch_up should find all vertices for no-filter pattern"
    );

    let names: Vec<&str> = results.iter().filter_map(|r| r["name"].as_str()).collect();
    assert!(names.contains(&"Alice"));
    assert!(names.contains(&"Bob"));
}

// ======================================================================
// Phase 6: Remaining planned tests
// ======================================================================

/// An edge filter is checked correctly via traversal; edges not
/// satisfying the filter do not produce matches.  After an update makes
/// the edge pass the filter, a match is reported.
#[tokio::test]
async fn test_edge_filter_check_traversal() {
    let db = test_db().await;

    // Edge filter on `directed`: only edges with award = 'Oscar'
    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-directed[WHERE award = 'Oscar']<-p:person->acted_in->m:movie
                    + p->awarded_and_acted->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create vertices and edges — directed WITHOUT award = 'Oscar'
    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed->movie:1 SET award = 'None'")
        .await
        .unwrap();

    // First catch_up: directed edge does not pass filter → 0 matches
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "awarded_and_acted").await,
        0,
        "No match when directed edge does not have award = 'Oscar'"
    );

    // Capture old state before update
    let old_directed = serde_json::json!({
        "in": "person:1",
        "out": "movie:1",
        "award": "None"
    });

    // Update directed edge to add award = 'Oscar'
    db.query("UPDATE directed SET award = 'Oscar' WHERE in = person:1 AND out = movie:1")
        .await
        .unwrap();

    // Process the edge update via check_edge (edge updates are detected
    // via touched_edges in the poller, not via catch_up's created_at sweep)
    let results = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger {
                before_state: Some(old_directed),
            },
        )
        .await
        .unwrap();

    assert!(
        !results.is_empty(),
        "Edge update that now passes filter should produce a match"
    );
    assert_eq!(
        count_results(&db, "awarded_and_acted").await,
        1,
        "Action edge should be created after edge filter is satisfied"
    );
}

/// A vertex filter on a known record ID is checked via
/// `vertex_id[WHERE <filter>]`; vertices not satisfying the filter are
/// excluded.  After a vertex update makes it pass, the match is reported
/// via catch_up's vertex sweep.
#[tokio::test]
async fn test_vertex_filter_check_traversal() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person[WHERE is_minor = false]->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    // Create person with is_minor = true (filter NOT passed)
    db.query("CREATE person:1 SET name = 'Clint', is_minor = true")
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

    // First catch_up: vertex filter not passed → 0 matches
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        0,
        "No match when vertex filter is_minor = false is not satisfied"
    );

    // Update vertex to pass the filter
    db.query("UPDATE person:1 SET is_minor = false")
        .await
        .unwrap();

    // Second catch_up: vertex sweep finds person:1 with updated_at > checkpoint
    // AND is_minor = false → re-evaluates connected edges → match
    let results = compiler.catch_up(&db).await.unwrap();
    assert!(
        !results.is_empty(),
        "Vertex update that satisfies filter should produce a match via catch_up"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "Action edge should be created after vertex filter is satisfied"
    );
}

/// For a wildcard edge pattern (`->?->`), adding a second edge
/// between the same vertices does not produce a second action edge because
/// the RELATE uses a deterministic ID (idempotent).
#[tokio::test]
async fn test_wildcard_edge_no_re_report() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->?->m:movie
                    + p->connected->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();

    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();

    // First edge: acted_in
    db.query("RELATE person:1->acted_in->movie:1")
        .await
        .unwrap();

    // Process via check_edge (wildcard table "?" cannot be swept by catch_up)
    let results = compiler
        .check_edge(
            &db,
            "acted_in",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1, "First wildcard edge should match");
    assert_eq!(
        count_results(&db, "connected").await,
        1,
        "Action edge should be created"
    );

    // Small delay to guarantee distinct timestamps
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Second edge: directed between the same vertices
    db.query("RELATE person:1->directed->movie:1")
        .await
        .unwrap();

    // Process second edge trigger
    let results2 = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();

    // The RELATE uses deterministic ID connected:[person:1, movie:1],
    // so the action table still has exactly 1 record (idempotent upsert).
    assert_eq!(
        count_results(&db, "connected").await,
        1,
        "Action table should still have exactly 1 record after second wildcard edge"
    );
    // check_edge may return a result (the wildcard matches any edge type),
    // but the action edge count proves no duplicate was created.
    let _ = results2;
}

/// `time::nano()` has microsecond resolution, so two edges written within the
/// same microsecond receive an identical `created_at`. The completing-piece
/// check uses a strict `<`, so on a tie neither edge sees the other and the
/// match is lost entirely — not merely reported twice or once, but never.
///
/// Write batching made such ties common in practice (observed as ~58% of runs
/// on a small input printing "No matches found."). This test forces the tie
/// deterministically by pinning `created_at` to a constant.
#[tokio::test]
async fn test_edges_sharing_created_at_still_match() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + p->acted_and_directed->m
                / -> m.title as movie, p.name as actor
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    // Pin both edge tables to the same created_at to force the tie.
    for table in ["acted_in", "directed"] {
        db.query(format!(
            "DEFINE FIELD OVERWRITE created_at ON TABLE {table} \
             VALUE $before.created_at ?? 1000 READONLY"
        ))
        .await
        .unwrap();
    }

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

    // Confirm the tie actually exists, so this test cannot silently stop
    // exercising the case it was written for.
    let mut r = db
        .query("RETURN array::distinct((SELECT VALUE created_at FROM acted_in) \
                .concat(SELECT VALUE created_at FROM directed))")
        .await
        .unwrap();
    let distinct: Vec<serde_json::Value> = r.take(0).unwrap();
    assert_eq!(distinct.len(), 1, "precondition: both edges share created_at");

    // Simulate the poller draining both touched edges.
    for (table, _) in [("acted_in", 0), ("directed", 1)] {
        compiler
            .check_edge(
                &db,
                table,
                "person:1",
                "movie:1",
                TriggerContext::EdgeTrigger { before_state: None },
            )
            .await
            .unwrap();
    }

    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "a tie in created_at must still produce exactly one match"
    );
}

/// A match must be reported exactly once even if the identical edge is written
/// again much later in the same process.
///
/// The suppression that matters happens at the source: the write path gives
/// every edge a deterministic record ID derived from its endpoints
/// (`get_action_content` in `graph/edges.rs`), so a re-write lands on the same
/// record and `RETURN BEFORE` reports the prior state. `check_edge` sees a
/// non-empty `before_state` and treats the edge as stale, so no match is
/// produced at all — nothing downstream (the action table, the printed set)
/// is relied on to hide it.
///
/// The test asserts the deterministic-ID precondition explicitly: if edge IDs
/// ever become random, the re-write would look like a brand-new edge, this
/// suppression would silently stop working, and this test must fail rather
/// than quietly stop covering the case.
#[tokio::test]
async fn test_match_not_reported_again_when_same_edge_rewritten_later() {
    let db = test_db().await;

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

    // Deterministic edge IDs, exactly as writer::build_statements emits them.
    let relate_acted = "RELATE person:1->acted_in:[person:1, movie:1]->movie:1 \
                        CONTENT {} RETURN BEFORE";
    let relate_directed = "RELATE person:1->directed:[person:1, movie:1]->movie:1 \
                           CONTENT {} RETURN BEFORE";

    db.query(relate_acted).await.unwrap();
    let mut r = db.query(relate_directed).await.unwrap();
    let before: Option<serde_json::Value> = r.take(0).unwrap();
    assert!(
        before.is_none(),
        "precondition: the first write of `directed` must have no before-state"
    );

    // The completing piece arrives → reported once.
    let first = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(first.len(), 1, "the completing edge reports the match once");

    // ...an hour later, the same rows are ingested again.
    let mut r = db.query(relate_directed).await.unwrap();
    let before_state: Option<serde_json::Value> = r.take(0).unwrap();
    assert!(
        before_state.is_some(),
        "precondition: a re-write must land on the same record and see prior \
         state — if edge IDs stop being deterministic this suppression breaks"
    );

    let second = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state },
        )
        .await
        .unwrap();
    assert!(
        second.is_empty(),
        "a re-written edge is stale and must not report the match again, got {second:?}"
    );

    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "and the action edge is not duplicated"
    );
}

/// The final report separates "already there when the run started" from "found
/// during this run" with a timestamp watermark rather than by remembering every
/// match that was printed. This pins that behaviour, including the part that
/// makes it safe to re-run: `created_at` is READONLY, so touching a
/// pre-existing match again must not push it across the watermark and cause it
/// to be reported a second time.
#[tokio::test]
async fn test_query_results_before_watermark_selects_only_preexisting() {
    let db = test_db().await;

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

    async fn nano(db: &Surreal<Any>) -> i64 {
        db.query("RETURN time::nano()")
            .await
            .unwrap()
            .take::<Option<i64>>(0)
            .unwrap()
            .unwrap()
    }

    // --- Run 1: Clint acts in and directs Unforgiven ---
    db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
    db.query("RELATE person:1->acted_in:[person:1, movie:1]->movie:1").await.unwrap();
    db.query("RELATE person:1->directed:[person:1, movie:1]->movie:1").await.unwrap();
    compiler.catch_up(&db).await.unwrap();
    assert_eq!(compiler.query_results(&db).await.unwrap().len(), 1);

    // --- A second run starts here ---
    let run_start = nano(&db).await;

    // --- Run 2: Greta acts in and directs Lady Bird ---
    db.query("CREATE person:2 SET name = 'Greta'").await.unwrap();
    db.query("CREATE movie:2 SET title = 'Lady Bird'").await.unwrap();
    db.query("RELATE person:2->acted_in:[person:2, movie:2]->movie:2").await.unwrap();
    db.query("RELATE person:2->directed:[person:2, movie:2]->movie:2").await.unwrap();
    // ...and run 1's rows are re-ingested unchanged, as a repeat run would do.
    db.query("RELATE person:1->acted_in:[person:1, movie:1]->movie:1").await.unwrap();
    compiler.catch_up(&db).await.unwrap();

    let all = compiler.query_results(&db).await.unwrap();
    assert_eq!(all.len(), 2, "both matches exist overall");

    let preexisting = compiler
        .query_results_before(&db, Some(run_start), false, None)
        .await
        .unwrap();
    assert_eq!(
        preexisting.len(),
        1,
        "only Clint's match predates run 2's start, got {preexisting:?}"
    );
    assert_eq!(preexisting[0]["person"], "Clint");
    assert_eq!(
        preexisting[0]["movie"], "Unforgiven",
        "re-touching a pre-existing match must not reset its created_at"
    );
}

/// A persistent DB across two process runs must not re-announce a match
/// `catch_up`'s stale checkpoint re-sweeps from run 1.
#[tokio::test]
async fn test_catch_up_does_not_reannounce_a_match_from_a_previous_run() {
    let db = test_db().await;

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

    // Run 1: catch_up on an empty DB, then ingestion.
    let run1_catch_up = compiler.catch_up(&db).await.unwrap();
    assert_eq!(run1_catch_up.len(), 0, "nothing exists yet");

    db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
    db.query("RELATE person:1->acted_in:[person:1, movie:1]->movie:1")
        .await
        .unwrap();
    db.query("RELATE person:1->directed:[person:1, movie:1]->movie:1")
        .await
        .unwrap();

    // The live poller finds this via check_edge as the completing edge arrives.
    let live = compiler
        .check_edge(
            &db,
            "directed",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(live.len(), 1, "run 1's live path reports the match once");

    // Run 2: a new process, same DB. catch_up must not re-announce this.
    let run2_catch_up = compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        run2_catch_up.len(),
        0,
        "a match already reported in a previous run must not be reported \
         again just because the process restarted, got {run2_catch_up:?}"
    );
}

/// A transient coalescer batch failure must not make an already-claimed
/// match look new again.
#[tokio::test]
async fn test_transient_batch_failure_does_not_unreport_a_match() {
    let db = test_db().await;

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

    // Already claimed once.
    let key = "acted_and_directed:[person:1, movie:1]";
    assert!(
        compiler.mark_reported(&db, None, key).await.unwrap(),
        "first claim is new"
    );

    // Re-checked, but the coalesced round trip fails transiently.
    let coalescer = crate::coalesce::Coalescer::new(std::sync::Arc::new(db.clone()));
    coalescer
        .fail_attempts
        .store(1, std::sync::atomic::Ordering::Relaxed);
    assert!(
        !compiler
            .mark_reported(&db, Some(&coalescer), key)
            .await
            .unwrap(),
        "a transient batch failure must not make an already-reported match \
         look new — that is exactly the cross-run duplicate bug"
    );
}

// --- edge_alternatives: `person->(rated, disliked)->movie` ---
//
// The parser has always captured every comma-separated alternative into
// `EdgePattern.edge_alternatives`, but every matcher used to read only the
// first one (`ep.edge`). These tests pin that a touched edge using ANY
// listed alternative — not just the first — participates in matching.

/// Single-edge pattern: the trigger-match gate (`check_edge_with`) must
/// accept a touched edge whose table is a non-primary alternative.
#[tokio::test]
async fn test_edge_alternatives_gate_accepts_non_primary_type() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->(rated, disliked)->m:movie
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    // Only the second alternative is ever written — never "rated".
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    let results = compiler
        .check_edge(
            &db,
            "disliked",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        1,
        "a touched edge on the second listed alternative type must match"
    );
    assert_eq!(count_results(&db, "engaged").await, 1);
}

/// Two-edge pattern: when the OTHER pattern is the trigger, resolving the
/// alternatives pattern's already-known-both-endpoints existence check
/// (`check_remaining_db`'s known/known branch) must look across every
/// alternative edge table, not just the primary one.
#[tokio::test]
async fn test_edge_alternatives_completing_piece_known_both_endpoints() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->(rated, disliked)->m:movie
                    p:person->watched->m:movie
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    // Pre-existing edge uses the second alternative, never "rated".
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    // Trigger the *other* pattern; check_remaining_db must resolve the
    // alternatives pattern by traversing across all its alternatives.
    db.query("RELATE person:1->watched->movie:1")
        .await
        .unwrap();
    let results = compiler
        .check_edge(
            &db,
            "watched",
            "person:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        1,
        "the completing-piece check must see the pre-existing edge even \
         though it used a non-primary alternative type"
    );
    assert_eq!(count_results(&db, "engaged").await, 1);
}

/// Three-vertex pattern, forward traversal: when only one endpoint of the
/// alternatives pattern is known, resolving the unknown endpoint
/// (`check_remaining_db`'s forward-traversal branch) must traverse across
/// every alternative edge table.
#[tokio::test]
async fn test_edge_alternatives_forward_traversal_resolves_unknown_endpoint() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->owns->d:device
                    p:person->(rated, disliked)->m:movie
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE device:1 SET label = 'TV'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    // Only the second alternative exists; m is not yet bound by the trigger.
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    let results = compiler
        .check_edge(
            &db,
            "owns",
            "person:1",
            "device:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        1,
        "resolving the unbound movie alias must traverse every alternative \
         edge type, not just the primary one"
    );
    assert_eq!(count_results(&db, "engaged").await, 1);
}

/// Same as the forward case, but the alternatives pattern's known endpoint
/// is on the "out" side, exercising `check_remaining_db`'s backward
/// (`<-`) traversal branch instead.
#[tokio::test]
async fn test_edge_alternatives_backward_traversal_resolves_unknown_endpoint() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    x:viewer->watched_alt->m:movie
                    p:person->(rated, disliked)->m:movie
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE viewer:1 SET name = 'Someone'")
        .await
        .unwrap();
    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    // Only the second alternative exists; p is not yet bound by the trigger.
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    let results = compiler
        .check_edge(
            &db,
            "watched_alt",
            "viewer:1",
            "movie:1",
            TriggerContext::EdgeTrigger { before_state: None },
        )
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        1,
        "resolving the unbound person alias must traverse every alternative \
         edge type via the backward branch"
    );
    assert_eq!(count_results(&db, "engaged").await, 1);
}

/// `check_vertex`'s reconnection query (used to re-check a vertex-filtered
/// edge pattern) must also traverse across every alternative edge type when
/// rediscovering the vertex's connected edges.
#[tokio::test]
async fn test_edge_alternatives_check_vertex_reconnects_via_non_primary_type() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->(rated, disliked)->m:movie[WHERE is_flagged == true]
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven', is_flagged = false")
        .await
        .unwrap();
    // Only the second alternative exists.
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    db.query("UPDATE movie:1 SET is_flagged = true")
        .await
        .unwrap();
    let results = compiler
        .check_vertex(&db, "movie:1", Some(serde_json::json!({"is_flagged": false})))
        .await
        .unwrap();
    assert_eq!(
        results.len(),
        1,
        "check_vertex must rediscover the connected edge via its \
         non-primary alternative type"
    );
    assert_eq!(count_results(&db, "engaged").await, 1);
}

/// Historical fallback (`join.rs`, reached via `query_results()` for
/// action-less/vertex-pattern-less patterns): the FROM-clause query used to
/// collect edge rows must cover every alternative edge table too.
#[tokio::test]
async fn test_edge_alternatives_join_fallback_covers_every_alternative() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->(rated, disliked)->m:movie
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    // Only the second alternative exists — never "rated".
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    let results = compiler.query_results(&db).await.unwrap();
    assert_eq!(
        results.len(),
        1,
        "the join.rs fallback must find edges written under any \
         alternative type, not just the primary one"
    );
    assert_eq!(results[0]["person"], "Clint");
}

/// The checkpoint sweep (`catch_up`) walks `input_edge_tables()` to know
/// which tables to SELECT from; that list must include every alternative
/// table, not just the primary one, or a pre-existing edge on a non-primary
/// alternative is invisible to the historical sweep.
#[tokio::test]
async fn test_edge_alternatives_catch_up_sweeps_every_alternative_table() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->(rated, disliked)->m:movie
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'")
        .await
        .unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'")
        .await
        .unwrap();
    // Pre-exists before any sweep — never written as "rated".
    db.query("RELATE person:1->disliked->movie:1")
        .await
        .unwrap();

    let matches = compiler.catch_up(&db).await.unwrap();
    assert_eq!(
        matches.len(),
        1,
        "catch_up must sweep the non-primary alternative table too"
    );
    assert_eq!(count_results(&db, "engaged").await, 1);
}

/// DDL: `compile()` must define `created_at`/`updated_at` on every
/// alternative edge table, not just the primary one — otherwise a write to
/// the non-primary table has no timestamp fields to populate.
#[test]
fn test_compile_defines_timestamp_fields_on_every_edge_alternative() {
    let compiler = PatternCompiler::new(
        r#"
                /
                    p:person->(rated, disliked)->m:movie
                    + p->engaged->m
                / -> m.title as movie, p.name as person
            "#,
    )
    .expect("Should parse");

    let statements = compiler.compile();

    for table in ["rated", "disliked"] {
        assert!(
            statements
                .iter()
                .any(|s| s.contains(&format!("DEFINE FIELD OVERWRITE created_at ON TABLE {table}"))),
            "Missing created_at on alternative edge table {table}"
        );
        assert!(
            statements
                .iter()
                .any(|s| s.contains(&format!("DEFINE FIELD OVERWRITE updated_at ON TABLE {table}"))),
            "Missing updated_at on alternative edge table {table}"
        );
    }
}

// --- ActionPattern.direction: `+ m<-acted_and_directed<-p` ---
//
// The parser has always captured which arrow the action was written with,
// but action_compile.rs ignored it and always RELATEd from_alias->edge->to_alias
// in textual order — so a reverse-arrow action created its edge backwards
// relative to what the arrow visually indicates.

/// A reverse-arrow action (`m<-edge<-p`) must create the edge pointing the
/// way the arrow indicates (person -> movie), not in textual left-to-right
/// order (which would be movie -> person).
#[tokio::test]
async fn test_action_reverse_arrow_creates_correctly_directed_edge() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + m<-acted_and_directed<-p
                / -> m as movieId, p as personId
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
    db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
    db.query("RELATE person:1->directed->movie:1").await.unwrap();
    compiler.catch_up(&db).await.unwrap();

    let mut res = db
        .query("SELECT in, out FROM ONLY acted_and_directed LIMIT 1")
        .await
        .unwrap();
    let row: Option<serde_json::Value> = res.take(0).unwrap();
    let row = row.expect("action edge should have been created");
    assert_eq!(
        row["in"], "person:1",
        "the arrow m<-edge<-p points from p to m, so the edge's `in` \
         (RELATE source) must be person, not movie"
    );
    assert_eq!(
        row["out"], "movie:1",
        "the arrow m<-edge<-p points from p to m, so the edge's `out` \
         (RELATE target) must be movie, not person"
    );
}

/// The final report's dedup (`query_results_before`'s action-table branch,
/// which reconstructs from/to aliases from the stored edge's `in`/`out`)
/// must recognize a reverse-arrow action's match as already-reported using
/// the exact same key the live path claimed — otherwise fixing the RELATE
/// direction alone would silently break dedup and re-report the match.
#[tokio::test]
async fn test_action_reverse_arrow_no_duplicate_final_report() {
    let db = test_db().await;

    let compiler = PatternCompiler::new(
        r#"
                /
                    m:movie<-acted_in<-p:person->directed->m:movie
                    + m<-acted_and_directed<-p
                / -> m as movieId, p as personId
            "#,
    )
    .unwrap();
    compiler.execute(&db).await.unwrap();

    db.query("CREATE person:1 SET name = 'Clint'").await.unwrap();
    db.query("CREATE movie:1 SET title = 'Unforgiven'").await.unwrap();
    db.query("RELATE person:1->acted_in->movie:1").await.unwrap();
    db.query("RELATE person:1->directed->movie:1").await.unwrap();

    // catch_up's live path marks the match reported via the alias-based key.
    let live_matches = compiler.catch_up(&db).await.unwrap();
    assert_eq!(live_matches.len(), 1, "catch_up should find the one match");
    assert_eq!(count_results(&db, "acted_and_directed").await, 1);

    // The final report must recognize it as already reported, not re-report
    // it a second time under a mismatched key.
    let final_report = compiler
        .query_results_before(&db, None, true, None)
        .await
        .unwrap();
    assert_eq!(
        final_report.len(),
        0,
        "the reverse-arrow match was already reported by catch_up; the \
         final report's read-back dedup key must match it, not re-report it"
    );
    assert_eq!(
        count_results(&db, "acted_and_directed").await,
        1,
        "no duplicate action edge should have been created"
    );
}
