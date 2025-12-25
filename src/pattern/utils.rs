use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use surrealdb::RecordId;
use tracing::debug;

use super::{
    event::Event,
    matching::{Direction, Pattern},
};

#[derive(Debug, Deserialize, Clone, PartialEq, Eq, Hash)]
pub enum Value {
    Single(RecordId),
    Multiple(Vec<RecordId>),
}

impl From<RecordId> for Value {
    fn from(record_id: RecordId) -> Self {
        Value::Single(record_id)
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Single(s.parse().unwrap())
    }
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Single(record_id) => write!(f, "{}", record_id),
            Value::Multiple(_) => Err(std::fmt::Error),
        }
    }
}

pub fn get_alias_value_from_cache<'a>(
    aliases: &'a HashMap<String, Value>,
    alias: String,
) -> &'a Value {
    aliases.get(&alias).unwrap()
}

pub async fn is_valid(
    query: surrealdb::method::Query<'_, surrealdb::engine::any::Any>,
) -> Option<bool> {
    let mut result = query.await.ok()?;
    Some(result.take::<Option<bool>>(0).ok()?.unwrap_or(false))
}

pub fn calculate_full_paths(
    relations: &BTreeMap<RecordId, Vec<RecordId>>,
    start_entry: &RecordId,
) -> Vec<HashMap<RecordId, RecordId>> {
    fn dfs(
        node: &RecordId,
        relations: &BTreeMap<RecordId, Vec<RecordId>>,
        current_path: &mut HashMap<RecordId, RecordId>,
        all_paths: &mut Vec<HashMap<RecordId, RecordId>>,
    ) {
        if let Some(children) = relations.get(node) {
            for child in children {
                current_path.insert(node.clone(), child.clone());
                dfs(child, relations, current_path, all_paths);
                current_path.remove(node);
            }
        } else {
            all_paths.push(current_path.clone());
        }
    }

    let mut all_paths = Vec::new();
    let mut current_path = HashMap::new();

    dfs(start_entry, relations, &mut current_path, &mut all_paths);

    all_paths
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_calculate_full_paths() {
        let start_entry: RecordId = "a:1".parse().unwrap();
        let child1: RecordId = "b:1".parse().unwrap();
        let child2: RecordId = "b:2".parse().unwrap();
        let child3: RecordId = "b:3".parse().unwrap();
        let grandchild1: RecordId = "c:1".parse().unwrap();
        let grandchild2: RecordId = "c:2".parse().unwrap();
        let grandchild3: RecordId = "c:3".parse().unwrap();
        let grandchild4: RecordId = "c:4".parse().unwrap();

        let relations = BTreeMap::from([
            (
                start_entry.clone(),
                vec![child1.clone(), child2.clone(), child3.clone()],
            ),
            (child1.clone(), vec![grandchild1.clone()]),
            (
                child3.clone(),
                vec![
                    grandchild2.clone(),
                    grandchild3.clone(),
                    grandchild4.clone(),
                ],
            ),
        ]);

        let paths = calculate_full_paths(&relations, &start_entry);

        assert_eq!(paths.len(), 5);
        assert_eq!(
            paths,
            vec![
                HashMap::from([
                    (start_entry.clone(), child1.clone()),
                    (child1.clone(), grandchild1.clone()),
                ]),
                HashMap::from([(start_entry.clone(), child2.clone()),]),
                HashMap::from([
                    (start_entry.clone(), child3.clone()),
                    (child3.clone(), grandchild2.clone()),
                ]),
                HashMap::from([
                    (start_entry.clone(), child3.clone()),
                    (child3.clone(), grandchild3.clone()),
                ]),
                HashMap::from([
                    (start_entry.clone(), child3.clone()),
                    (child3.clone(), grandchild4.clone()),
                ])
            ]
        );
    }
}

pub fn find_new_elements(
    old_map: &BTreeMap<RecordId, Vec<RecordId>>,
    new_map: &BTreeMap<RecordId, Vec<RecordId>>,
) -> BTreeMap<RecordId, Vec<RecordId>> {
    let mut new_elements = BTreeMap::new();

    for (key, new_vec) in new_map {
        if let Some(old_vec) = old_map.get(key) {
            let old_set: BTreeSet<_> = old_vec.iter().collect();
            let new_set: BTreeSet<_> = new_vec.iter().collect();

            let difference: Vec<_> = new_set.difference(&old_set).cloned().cloned().collect();

            if !difference.is_empty() {
                new_elements.insert(key.clone(), difference);
            }
        } else {
            new_elements.insert(key.clone(), new_vec.clone());
        }
    }

    new_elements
}

pub fn get_matched_pattern_index_and_store_aliases(
    event: &Event,
    patterns: &[Pattern],
    aliases: &mut HashMap<String, Value>,
) -> Option<usize> {
    debug!(?event);
    debug!(?patterns);
    match &event {
        Event::Edge { id, r#in, out, .. } => {
            // Get the edge type from the ID rather than the whole ID string
            let edge_type = id.table();
            debug!("Edge type from ID: {}", edge_type);

            patterns.iter().position(|pattern| {
                let Pattern::Edge(edge_pattern) = pattern;
                debug!(?r#in, ?out, ?id, ?pattern, ?edge_pattern);

                if edge_type != edge_pattern.edge {
                    return false;
                }
                let (expected_in_table, expected_out_table, alias_in, alias_out) =
                    match edge_pattern.direction {
                        Direction::Right => {
                            debug!("Right direction found");
                            (
                                edge_pattern.v2_table.clone(),
                                edge_pattern.v1_table.clone(),
                                &edge_pattern.v2_alias_info.alias,
                                &edge_pattern.v1_alias_info.alias,
                            )
                        }
                        Direction::Left => {
                            debug!("Left direction found");
                            (
                                edge_pattern.v1_table.clone(),
                                edge_pattern.v2_table.clone(),
                                &edge_pattern.v1_alias_info.alias,
                                &edge_pattern.v2_alias_info.alias,
                            )
                        }
                    };

                debug!(
                    ?expected_in_table,
                    ?expected_out_table,
                    ?alias_in,
                    ?alias_out
                );
                if r#in.table() == expected_in_table && out.table() == expected_out_table {
                    if let Some(alias) = alias_in {
                        aliases.insert(alias.clone(), r#in.clone().into());
                    }
                    if let Some(alias) = alias_out {
                        aliases.insert(alias.clone(), out.clone().into());
                    }
                    return true;
                }
                return false;
            })
        }
    }
}
