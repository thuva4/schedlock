use schedlock_core::conformance;
use schedlock_postgres::PostgresStore;
use std::{sync::Arc, time::Duration};
use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn cluster() {
    let tag = std::env::var("DB_TAG").unwrap_or_else(|_| "16".into());
    let db = GenericImage::new("postgres", tag.as_str())
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_PASSWORD", "test")
        .start()
        .await
        .unwrap();
    let host = db.get_host().await.unwrap();
    let port = db.get_host_port_ipv4(5432.tcp()).await.unwrap();
    let url = format!("postgres://postgres:test@{host}:{port}/postgres");
    let store = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            match PostgresStore::connect(&url).await {
                Ok(store) => break Arc::new(store),
                Err(e) => {
                    eprintln!("waiting for postgres: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    })
    .await
    .unwrap();
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    conformance::clustered_claims(store.clone()).await;
    conformance::recovery(store.clone()).await;
    conformance::recurrence(store.clone()).await;
    conformance::drain(store).await;
}
