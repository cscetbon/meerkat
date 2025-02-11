use serde::Deserialize;
use surrealdb::sql::{Thing, Value};

#[derive(Deserialize)]
pub enum Event {
    Edge {
        id: Value,
        r#in: Thing,
        out: Thing,
        timestamp: Value,
    },
}
