use schedlock_core::*;
use schedlock_mariadb::MariaDbStore;
use std::{sync::Arc, time::Duration};
use testcontainers::{GenericImage, ImageExt, core::IntoContainerPort, runners::AsyncRunner};

#[path = "cluster/locking.rs"]
mod locking;
#[path = "cluster/migrations.rs"]
mod migrations;
#[path = "cluster/profile.rs"]
mod profile;

struct Database {
    _container: testcontainers::ContainerAsync<GenericImage>,
    store: Arc<MariaDbStore>,
    pool: sqlx::MySqlPool,
    url: String,
}

impl Database {
    async fn empty() -> Self {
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
        let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
        Self {
            _container: db,
            store,
            pool,
            url,
        }
    }

    async fn ready() -> Self {
        let db = Self::empty().await;
        db.store.migrate().await.unwrap();
        db
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn verified_tls_and_demoted_sessions() {
    let db = Database::ready().await;
    let url = db.url;
    // The test container has no trusted server certificate. Even a URL
    // explicitly disabling TLS must not downgrade the verified constructor.
    assert!(
        MariaDbStore::connect_verified(
            &format!("{url}?ssl-mode=DISABLED"),
            std::num::NonZeroU32::new(2).unwrap()
        )
        .await
        .is_err()
    );
    let due = Utc::now() - chrono::Duration::minutes(1);
    let check = MariaDbStore::pool_options()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    for idle in [true, false] {
        let mut session = check.acquire().await.unwrap();
        let old_id: i64 = sqlx::query_scalar("SELECT CAST(CONNECTION_ID() AS SIGNED)")
            .fetch_one(&mut *session)
            .await
            .unwrap();
        sqlx::query("SET SESSION tx_read_only = 1")
            .execute(&mut *session)
            .await
            .unwrap();
        session.return_to_pool().await;
        if idle {
            // The checkout probe evicts an idle read-only session.
            tokio::time::sleep(Duration::from_millis(1100)).await;
        } else {
            // An immediate checkout skips the probe. The failed write must
            // retire the demoted session before the next checkout.
            let err = MariaDbStore::new(check.clone())
                .insert(Trigger::once("demoted", due))
                .await
                .unwrap_err();
            assert_eq!(err.diagnostic_code(), "1792");
            assert!(err.is_retryable());
        }
        let replacement: i64 = sqlx::query_scalar("SELECT CAST(CONNECTION_ID() AS SIGNED)")
            .fetch_one(&check)
            .await
            .unwrap();
        assert_ne!(old_id, replacement);
    }
    check.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn outbox_rollback() {
    let db = Database::ready().await;
    let store = db.store;
    let pool = db.pool;

    let target = Route::new("rollback", 0, 1).unwrap();
    store.declare_queue(&target, 0).await.unwrap();
    store
        .insert(Trigger::once(
            "publish",
            Utc::now() - Duration::from_secs(1),
        ))
        .await
        .unwrap();
    let lease = store
        .claim_due_triggers(1, Duration::from_secs(60))
        .await
        .unwrap()[0]
        .lease;
    // The destination insert succeeds first. Reject the source write in the same transaction.
    sqlx::query("ALTER TABLE schedlock_triggers ADD CONSTRAINT block_completion CHECK (state <> 'Completed')")
        .execute(&pool).await.unwrap();
    assert!(store.dispatch(lease, &target).await.is_err());
    assert!(
        store
            .list_queue(&target, None, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.get(lease.id).await.unwrap().unwrap().lease_id,
        Some(lease.token)
    );
    assert_eq!(store.history(lease.id, 0, 10).await.unwrap().len(), 1);
    sqlx::query("ALTER TABLE schedlock_triggers DROP CONSTRAINT block_completion")
        .execute(&pool)
        .await
        .unwrap();
    let delivery = store.dispatch(lease, &target).await.unwrap();
    let rows = store.list_queue(&target, None, None, 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, delivery);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn outbox() {
    let db = Database::ready().await;
    let store = db.store;
    conformance::outbox(store.clone()).await;
    conformance::outbox_payload_limit(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn handlers() {
    let db = Database::ready().await;
    let store = db.store;
    conformance::handler_admission(store.clone()).await;
    conformance::handler_errors(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn routing() {
    let db = Database::ready().await;
    let store = db.store;
    conformance::routing(store.clone()).await;
    conformance::partitions_and_priority(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn administration() {
    let db = Database::ready().await;
    let store = db.store;
    conformance::retention(store.clone()).await;
    conformance::administration(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn leases() {
    let db = Database::ready().await;
    let store = db.store;
    conformance::clustered_claims(store.clone()).await;
    conformance::recovery(store.clone()).await;
    conformance::recurrence(store.clone()).await;
    conformance::concurrent_lease_updates(store.clone()).await;
    conformance::drain(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "nightly stress test, requires Docker"]
async fn concurrency_stress() {
    let db = Database::ready().await;
    conformance::concurrency_stress(db.store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn sustained_load() {
    let Ok(seconds) = std::env::var("LOAD_SECONDS") else {
        return;
    };
    let db = Database::ready().await;
    conformance::sustained_load(db.store, Duration::from_secs(seconds.parse().unwrap())).await;
}
