use std::collections::{BTreeMap, BTreeSet, HashMap};
use surrealdb::{
    engine::any::Any,
    sql::{Thing, Value},
    Surreal,
};

use super::{
    event::Event,
    pattern::{Direction, EdgePattern, Pattern},
};

pub fn get_alias_value_from_cache<'a>(
    aliases: &'a HashMap<String, Thing>,
    alias: String,
) -> &'a Value {
    aliases.get(&alias).unwrap()
}

pub async fn is_valid(db: &Surreal<Any>, query: String) -> Option<bool> {
    let mut result = db.query(query).await.ok()?;
    Some(result.take::<Option<bool>>(0).ok()?.unwrap_or(false))
}

pub fn calculate_full_paths(
    relations: &BTreeMap<Thing, Vec<Thing>>,
    start_entry: &Thing,
) -> Vec<HashMap<Thing, Thing>> {
    fn dfs(
        node: &Thing,
        relations: &BTreeMap<Thing, Vec<Thing>>,
        current_path: &mut HashMap<Thing, Thing>,
        all_paths: &mut Vec<HashMap<Thing, Thing>>,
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

pub async fn collect_related_v2_items(
    db: &Surreal<Any>,
    v1_item: &Value,
    v2_alias_info: &Option<String>,
    v2_table: &String,
    group: &Vec<(EdgePattern, String)>,
    timestamp_condition: &str,
    relations: &mut BTreeMap<Thing, Vec<Thing>>,
    collected_aliases: &mut HashMap<Value, Value>,
) -> Option<()> {
    match v2_alias_info {
        Some(v2_alias) => {
            let queries: Vec<String> = group
                .iter()
                .map(|(pattern, direction)| {
                    format!(
                        "{}{direction}({} where {timestamp_condition}){direction}{}",
                        v1_item, pattern.edge, v2_table
                    )
                })
                .collect();

            let mut results: Option<Vec<Value>> = None;
            for query in queries {
                let mut result = db.query(query).await.ok()?;
                let v: Vec<Value> = result.take::<Vec<Value>>(0).ok()?;
                results = match results {
                    Some(existing_results) => Some(
                        existing_results
                            .into_iter()
                            .filter(|item| v.contains(item))
                            .collect(),
                    ),
                    None => Some(v),
                };
            }
            let results = results.unwrap_or_default();
            if results.is_empty() {
                dbg!(format!(
                    "(v1({v1_item}), v2({v2_alias})) can't find a match"
                ));
                return None;
            }
            // TODO: should we ensure we don't have duplicates ? I don't think so
            relations
                .entry(v1_item.clone().to_string().parse().unwrap())
                .or_insert_with(Vec::new)
                .extend(
                    results
                        .iter()
                        .map(|v| v.clone().to_string().parse().unwrap()),
                );

            if let Value::Array(a) = collected_aliases
                .entry(Value::from(v2_alias.clone()))
                .or_insert_with(|| Value::from(Vec::<Value>::new()))
            {
                if !a.is_empty() {
                    *a = a
                        .iter()
                        .cloned()
                        .filter(|item| results.contains(item))
                        .collect::<Vec<_>>()
                        .into();
                } else {
                    let values = results.into_iter().collect::<Vec<_>>();
                    a.extend(values);
                }
            }
        }
        None => {
            for (pattern, direction) in group {
                let query = format!(
                    "{}{direction}({} where {timestamp_condition}){direction}{} != []",
                    v1_item, pattern.edge, v2_table,
                );

                if !is_valid(db, query).await? {
                    dbg!(format!("(v1{v1_item}, None) is not valid"));
                    return None;
                }
            }
        }
    }
    Some(())
}

pub fn find_new_elements(
    old_map: &BTreeMap<Thing, Vec<Thing>>,
    new_map: &BTreeMap<Thing, Vec<Thing>>,
) -> BTreeMap<Thing, Vec<Thing>> {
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
    aliases: &mut HashMap<String, Thing>,
) -> Option<usize> {
    match &event {
        Event::Edge { id, r#in, out, .. } => patterns.iter().position(|pattern| {
            let Pattern::Edge(edge_pattern) = pattern;
            if id.to_string().contains(&edge_pattern.edge) {
                match edge_pattern.direction {
                    Direction::Right => {
                        if r#in == &Value::from(edge_pattern.v1_table.clone())
                            && out == &Value::from(edge_pattern.v2_table.clone())
                        {
                            if let Some(v1_alias) = &edge_pattern.v1_alias_info.alias {
                                aliases.insert(v1_alias.clone(), r#in.clone().into());
                            }
                            if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
                                aliases.insert(v2_alias.clone(), out.clone().into());
                            }
                            return true;
                        }
                    }
                    Direction::Left => {
                        if r#in == &Value::from(edge_pattern.v2_table.clone())
                            && out == &Value::from(edge_pattern.v1_table.clone())
                        {
                            if let Some(v2_alias) = &edge_pattern.v2_alias_info.alias {
                                aliases.insert(v2_alias.clone(), r#in.clone().into());
                            }
                            if let Some(v1_alias) = &edge_pattern.v1_alias_info.alias {
                                aliases.insert(v1_alias.clone(), out.clone().into());
                            }
                            return true;
                        }
                    }
                }
            }
            false
        }),
    }
}
