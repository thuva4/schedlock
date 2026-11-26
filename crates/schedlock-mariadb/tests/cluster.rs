use schedlock_core::conformance;
use schedlock_mariadb::MariaDbStore;
use std::{sync::Arc, time::Duration};
use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn cluster() {
    let tag = std::env::var("DB_TAG").unwrap_or_else(|_| "11.4".into());
    let db = GenericImage::new("mariadb", tag.as_str())
        .with_exposed_port(3306.tcp())
        .with_env_var("MARIADB_ROOT_PASSWORD", "test")
        .with_env_var("MARIADB_DATABASE", "schedlock")
        .with_env_var("MARIADB_USER", "schedlock")
        .with_env_var("MARIADB_PASSWORD", "test")
        .start()
        .await
        .unwrap();
    let host = db.get_host().await.unwrap();
    let port = db.get_host_port_ipv4(3306.tcp()).await.unwrap();
    let url = format!("mysql://schedlock:test@{host}:{port}/schedlock");
    let store = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            match MariaDbStore::connect(&url).await {
                Ok(store) => break Arc::new(store),
                Err(e) => {
                    eprintln!("waiting for mariadb: {e}");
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
