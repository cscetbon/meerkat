use surrealdb::engine::any::{connect, Any};
use surrealdb::{opt::auth::Root, Surreal};

#[derive(Clone)]
pub struct Database {
    pub client: Surreal<Any>,
}

impl Database {
    pub async fn new(
        url: &str,
        ns: Option<String>,
        db: Option<String>,
        username: Option<String>,
        password: Option<String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let client = connect(url).await?;
        if let (Some(username), Some(password)) = (username.as_deref(), password.as_deref()) {
            client
                .signin(Root {
                    username: username.to_string(),
                    password: password.to_string(),
                })
                .await?;
        }
        let ns = ns.expect("Namespace is required");
        let db = db.expect("Database is required");
        client.use_ns(&ns).use_db(&db).await?;
        Ok(Self { client })
    }
}
