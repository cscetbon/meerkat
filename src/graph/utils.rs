use std::collections::{BTreeMap, HashMap};
use vrl::{prelude::Value, value::KeyString};

pub fn filter_out_sub_objects(map: BTreeMap<KeyString, Value>) -> HashMap<String, Value> {
    map.into_iter()
        .filter(|(k, v)| {
            k != "id" && !matches!(v, Value::Object(inner_map) if inner_map.contains_key("id"))
        })
        .map(|(k, v)| (k.to_string(), v))
        .collect::<HashMap<_, _>>()
}
