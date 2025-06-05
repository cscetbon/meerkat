use serde::Deserialize;
use surrealdb::{Error, RecordId};
use tracing::debug;

#[derive(Deserialize, Clone, Debug)]
pub enum Event {
    Edge {
        id: RecordId,
        r#in: RecordId,
        out: RecordId,
        timestamp: chrono::DateTime<chrono::Utc>,
    },
}

impl Event {
    pub async fn vertices_exist(
        &self,
        db: &surrealdb::Surreal<impl surrealdb::Connection>,
    ) -> Result<bool, Error> {
        let Event::Edge { id, .. } = self;

        // temporarily shows everything that is stored in corresponding table
        let query = format!("SELECT * FROM type::table(record::table({id}))");
        let result = db.query(query.clone()).await?;
        debug!(?query, ?result);

        let query = format!(r#"array::all({id}.id.*.*)"#);
        let mut result = db.query(query.clone()).await?;
        debug!(?query, ?result);
        Ok(result.take::<Option<bool>>(0)?.unwrap_or(false))
    }
}
