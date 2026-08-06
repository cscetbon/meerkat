use std::collections::BTreeMap;
use vrl::{compiler::Target, path::OwnedTargetPath, prelude::Value, value::KeyString};

/// Strips the `id` field and any nested object that itself carries an `id` field (i.e. any
/// nested vertex/edge reference), leaving only the plain properties of `map`.
pub fn remove_sub_objects(map: BTreeMap<KeyString, Value>) -> BTreeMap<KeyString, Value> {
    map.into_iter()
        .filter(|(k, v)| {
            k != "id" && !matches!(v, Value::Object(inner_map) if inner_map.contains_key("id"))
        })
        .collect()
}

/// Appends `items` to the array at `path` (e.g. `_meerkat_.vertices` / `_meerkat_.edges`),
/// creating the array if it doesn't already exist. Shared by `create_vertex!`/`create_edges!`.
pub fn append_to_array(
    target: &mut dyn Target,
    path: &OwnedTargetPath,
    mut items: Vec<Value>,
) -> Result<(), String> {
    if let Some(Value::Array(arr)) = target.target_get_mut(path)? {
        arr.append(&mut items);
        return Ok(());
    }
    target.target_insert(path, Value::Array(items))?;
    Ok(())
}
