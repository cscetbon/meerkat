use std::collections::{BTreeMap, HashMap};
use vrl::{prelude::Value, value::KeyString};

pub fn filter_out_sub_objects(map: BTreeMap<KeyString, Value>) -> HashMap<String, Value> {
    map.into_iter()
        .filter(|(k, v)| {
            if k == "id" {
                false
            } else if let Value::Object(inner_map) = v {
                !inner_map.contains_key("id")
            } else {
                true
            }
        })
        .map(|(k, v)| (k.to_string(), v))
        .collect::<HashMap<_, _>>()
}
