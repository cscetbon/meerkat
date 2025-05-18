use regex::Regex;
use std::sync::LazyLock;
use surrealdb::RecordId;
use tracing::debug;

static RE_SPLIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"->|<-").unwrap());

pub fn get_relations(input: String) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut last_end = 0;

    for mat in RE_SPLIT.find_iter(&input) {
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
    for i in (1..parts.len()).step_by(4) {
        if parts[i] != parts[i + 2] {
            return Err(format!(
                "Mixed direction of edges in the input string {input}"
            ));
        }
    }
    let mut relations = Vec::new();
    let mut i = 0;

    while i + 4 < parts.len() {
        relations.push(format!(
            "{}{}{}{}{}",
            parts[i],
            parts[i + 1],
            parts[i + 2],
            parts[i + 3],
            parts[i + 4]
        ));
        i += 4;
    }

    Ok(relations)
}

pub fn get_node_id(node: &serde_json::Value, field: &str) -> RecordId {
    let node_id = node.get(field).expect("field not found in node");
    let node_id_map = node_id
        .as_object()
        .expect("node ID should be a map with one element");
    debug!("Node ID map: {:?}", node_id_map);
    let (key, value) = node_id_map
        .iter()
        .next()
        .expect("node ID map should have one element");
    let value = match &value {
        serde_json::Value::String(s) => format!("`{}`", s),
        serde_json::Value::Array(a) => {
            let formatted_values: Vec<String> = a
                .iter()
                .filter_map(|item| match item {
                    serde_json::Value::Object(map) => {
                        if let Some((k, v)) = map.iter().next() {
                            let value = match v {
                                serde_json::Value::String(s) => format!("`{}`", s),
                                _ => v.to_string(),
                            };
                            Some(format!("{}:{}", k, value))
                        } else {
                            None
                        }
                    }
                    _ => Some(item.to_string()),
                })
                .collect();
            format!("[{}]", formatted_values.join(", "))
        }
        _ => value.to_string(),
    };
    let node_id: RecordId = format!("{key}:{value}")
        .parse()
        .expect("couldn't parse RecordId");
    debug!("RecordId: {:?}", node_id);
    node_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_get_node_id_with_string_value() {
        let node = json!({
            "id": {
                "table": "123"
            }
        });
        let field = "id";
        let result = get_node_id(&node, field);
        assert_eq!(result.to_string(), "table:⟨123⟩");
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
        assert_eq!(result.to_string(), "table:123");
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
        assert_eq!(result.to_string(), "table:[key1:value1, key2:value2]");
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
        assert_eq!(result.to_string(), "table:[key1:123, key2:true]");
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
        assert_eq!(result.to_string(), "table:[11181, 1411, key1:123]");
    }
}
