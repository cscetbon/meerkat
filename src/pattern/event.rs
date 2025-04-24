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

impl Event {
    pub async fn vertices_exist(
        &self,
        db: &surrealdb::Surreal<impl surrealdb::Connection>,
    ) -> Result<bool, Error> {
        let Event::Edge { id, .. } = self;

        let query = format!("SELECT * FROM type::table(record::table({id}))");
        dbg!(&query);
        let result = db.query(query).await?;
        dbg!(&result);

        let query = format!(r#"array::all({id}.id.*.*)"#);
        dbg!(&query);
        let mut result = db.query(query).await?;
        dbg!(&result);
        Ok(result.take::<Option<bool>>(0)?.unwrap_or(false))
    }
}
