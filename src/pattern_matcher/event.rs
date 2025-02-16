use serde::Deserialize;
use surrealdb::RecordId;

#[derive(Deserialize)]
pub enum Event {
    Edge {
        id: RecordId,
        r#in: RecordId,
        out: RecordId,
        timestamp: chrono::DateTime<chrono::Utc>,
    },
}
