use regex::Regex;
use std::sync::LazyLock;
use surrealdb::types::{Array, RecordId, RecordIdKey, Value};

/// The error type of every fallible function in the matching call chain.
/// `Send + Sync` so their futures can be spawned and run concurrently.
pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Shared exponential-backoff strategy: a `base_ms` delay that doubles up to
/// `max_delay`, jittered, for up to `attempts` tries. `base_ms` must be even. Used by `writer::flush`
/// and `coalesce::flush`, whose retry *loops* differ enough (a permanent-error
/// short-circuit in one, none in the other; a second per-statement retry axis
/// in the other) that only the strategy construction itself is shared.
pub(crate) fn backoff_strategy(
    base_ms: u64,
    max_delay: std::time::Duration,
    attempts: usize,
) -> impl Iterator<Item = std::time::Duration> {
    use tokio_retry::strategy::{ExponentialBackoff, jitter};
    // `from_millis` sets the base that is raised to the n-th power, not the
    // first delay: base 2 doubles, and the factor scales it to `base_ms`.
    ExponentialBackoff::from_millis(2)
        .factor(base_ms / 2)
        .max_delay(max_delay)
        .map(jitter)
        .take(attempts)
}

/// Parse a SurrealDB record ID string (e.g. "person:1") into a RecordId.
pub fn parse_record_id(s: &str) -> RecordId {
    let (table, key_str) = s.split_once(':').expect("Invalid record ID format");
    let key = key_str.parse::<i64>()
        .map(RecordIdKey::Number)
        .unwrap_or_else(|_| RecordIdKey::String(key_str.to_string()));
    RecordId::new(table, key)
}

static RE_SPLIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"->|<-").unwrap());

/// Split a chained edge spec (`a->e->b->f->c`) into its individual
/// relations (`a->e->b`, `b->f->c`), rejecting mixed directions.
pub fn get_relations(input: &str) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut last_end = 0;

    for mat in RE_SPLIT.find_iter(input) {
        if last_end != mat.start() {
            parts.push(&input[last_end..mat.start()]);
        }
        parts.push(mat.as_str());
        last_end = mat.end();
    }

    if last_end < input.len() {
        parts.push(&input[last_end..]);
    }

    if parts.len() % 4 != 1 {
        return Err(format!(
            "Invalid number of elements in the input string {input}"
        ));
    }
    // Consecutive relations share their boundary vertex: `[v, dir, e, dir, v]`
    // windows starting every 4th part.
    let relations = parts.array_windows::<5>().step_by(4);
    if relations.clone().any(|[_, d1, _, d2, _]| d1 != d2) {
        return Err(format!(
            "Mixed direction of edges in the input string {input}"
        ));
    }
    Ok(relations.map(|w| w.concat()).collect())
}

fn json_to_value(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Number(n) if let Some(i) = n.as_i64() => Value::Number(i.into()),
        serde_json::Value::Number(n) => Value::String(n.to_string()),
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Object(map) if let Some((k, v)) = map.iter().next() => {
            Value::RecordId(RecordId::new(k.as_str(), json_to_key(v)))
        }
        _ => Value::None,
    }
}

fn json_to_key(v: &serde_json::Value) -> RecordIdKey {
    match v {
        serde_json::Value::String(s) => RecordIdKey::String(s.clone()),
        serde_json::Value::Number(n) => RecordIdKey::Number(n.as_i64().unwrap_or(0)),
        serde_json::Value::Array(a) => {
            RecordIdKey::Array(Array::from(a.iter().map(json_to_value).collect::<Vec<_>>()))
        }
        _ => RecordIdKey::String(v.to_string()),
    }
}

/// Extract a row's "id" field as a record-id string, handling both plain
/// string ids and SurrealDB's non-string id representations.
pub fn row_id_string(row: &serde_json::Value) -> Option<String> {
    row.get("id").map(|id_val| match id_val.as_str() {
        Some(s) => s.to_string(),
        None => id_val.to_string(),
    })
}

pub fn get_node_id(node: &serde_json::Value, field: &str) -> RecordId {
    let node_id = node.get(field).expect("field not found in node");
    let node_id_map = node_id
        .as_object()
        .expect("node ID should be a map with one element");
    let (table, value) = node_id_map
        .iter()
        .next()
        .expect("node ID map should have one element");
    RecordId::new(table.as_str(), json_to_key(value))
}

/// Shared test-only helpers, reused across `main.rs`'s, `writer.rs`'s, and
/// `pattern/compiler_tests.rs`'s test modules to avoid copy-pasting the same
/// in-memory DB setup dozens of times.
#[cfg(test)]
pub(crate) mod testutil {
    use surrealdb::Surreal;
    use surrealdb::engine::any::Any;

    pub(crate) async fn test_db() -> Surreal<Any> {
        let db = surrealdb::engine::any::connect("mem://").await.unwrap();
        db.use_ns("test").use_db("test").await.unwrap();
        db
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use surrealdb::types::ToSql;

    #[test]
    fn backoff_delays_double_from_the_base_up_to_the_cap() {
        let ceilings = [500, 1000, 2000, 4000, 4000].map(std::time::Duration::from_millis);
        // Jitter draws each delay uniformly from zero to its ceiling, so the
        // largest of many samples sits close to that ceiling.
        let mut largest = [std::time::Duration::ZERO; 5];
        for _ in 0..200 {
            let delays = backoff_strategy(500, std::time::Duration::from_secs(4), 5);
            for (max, delay) in largest.iter_mut().zip(delays) {
                *max = (*max).max(delay);
            }
        }
        for (max, ceiling) in largest.into_iter().zip(ceilings) {
            assert!(
                max <= ceiling && max > ceiling / 2,
                "largest delay {max:?} is not just under {ceiling:?}"
            );
        }
    }

    #[test]
    fn test_get_node_id_with_string_value() {
        let node = json!({
            "id": {
                "table": "123"
            }
        });
        let field = "id";
        let result = get_node_id(&node, field);
        assert_eq!(result.to_sql(), "table:`123`");
    }

    #[test]
    fn test_get_node_id_with_integer_value() {
        let node = json!({
            "id": {
                "table": 123
            }
        });
        let field = "id";
        let result = get_node_id(&node, field);
        assert_eq!(result.to_sql(), "table:123");
    }

    #[test]
    fn test_get_node_id_with_array_value() {
        let node = json!({
            "id": {
                "table": [
                    { "key1": "value1" },
                    { "key2": "value2" }
                ]
            }
        });
        let field = "id";
        let result = get_node_id(&node, field);
        assert_eq!(result.to_sql(), "table:[key1:value1, key2:value2]");
    }

    #[test]
    #[should_panic(expected = "node ID should be a map with one element")]
    fn test_get_node_id_with_invalid_node_structure() {
        let node = json!({
            "id": "invalid_structure"
        });
        let field = "id";
        get_node_id(&node, field);
    }

    #[test]
    #[should_panic(expected = "node ID map should have one element")]
    fn test_get_node_id_with_empty_map() {
        let node = json!({
            "id": {}
        });
        let field = "id";
        get_node_id(&node, field);
    }

    #[test]
    fn test_get_node_id_with_non_string_value_in_array() {
        let node = json!({
            "id": {
                "table": [
                    { "key1": 123 },
                    { "key2": true }
                ]
            }
        });
        let field = "id";
        let result = get_node_id(&node, field);
        assert_eq!(result.to_sql(), "table:[key1:123, key2:true]");
    }

    #[test]
    fn test_get_node_id_with_mixed_value_in_array() {
        let node = json!({
            "id": {
                "table": [
                    11181,
                    1411,
                    { "key1": 123 },
                ]
            }
        });
        let field = "id";
        let result = get_node_id(&node, field);
        assert_eq!(result.to_sql(), "table:[11181, 1411, key1:123]");
    }
}
