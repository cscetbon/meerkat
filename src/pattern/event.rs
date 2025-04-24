use serde::Deserialize;
use surrealdb::{Error, RecordId};

#[derive(Deserialize, Clone, Debug)]
pub enum Event {
    Edge {
        id: RecordId,
        r#in: RecordId,
        out: RecordId,
        timestamp: chrono::DateTime<chrono::Utc>,
    },
}
