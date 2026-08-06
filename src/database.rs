use surrealdb::engine::any::{connect, Any};
use surrealdb::{opt::auth::Root, Surreal};

pub async fn connect_db(
    url: &str,
    ns: &str,
    db: &str,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<Surreal<Any>, Box<dyn std::error::Error>> {
    let client = connect(url).await?;
    if let (Some(username), Some(password)) = (username, password) {
        client
            .signin(Root {
                username: username.to_string(),
                password: password.to_string(),
            })
            .await?;
    }
    client.use_ns(ns).use_db(db).await?;
    Ok(client)
}
