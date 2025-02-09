use serde::Deserialize;
use surrealdb::sql::Value;

#[derive(Deserialize)]
pub enum Event {
    Edge {
        id: Value,
        r#in: Value,
        out: Value,
        timestamp: Value,
    },
}
