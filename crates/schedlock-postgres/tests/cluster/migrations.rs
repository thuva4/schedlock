use super::*;

#[test]
fn exported_schema_matches_migrations() {
    let migrator = sqlx::migrate!();
    let sql: String = migrator.iter().map(|m| m.sql.as_ref()).collect();
    assert_eq!(sql, schedlock_postgres::SCHEMA);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn migrate_twice_preserves_jobs() {
    let db = Database::ready().await;
    let fillfactor: bool = sqlx::query_scalar(
        "SELECT COALESCE('fillfactor=50' = ANY(reloptions), false)
         FROM pg_class WHERE oid='schedlock_triggers'::regclass",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(fillfactor);
    let store = db.store;
    let due = Utc::now() - chrono::Duration::minutes(1);
    let job = Trigger::once("test", due).payload("preserved");
    let id = job.id;
    store.insert(job).await.unwrap();

    store.migrate().await.unwrap();
    let row = store.get(id).await.unwrap().unwrap();
    assert_eq!(row.trigger.payload, "preserved");
    assert_eq!(row.state, State::Pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn corrupt_definition_does_not_block_claims() {
    let db = Database::ready().await;
    let store = db.store;
    let pool = db.pool;
    let due = Utc::now() - chrono::Duration::minutes(1);
    let valid = Trigger::once("valid", due);
    let id = valid.id;
    store.insert(valid).await.unwrap();
    let corrupt = Trigger::once("invalid", due - chrono::Duration::minutes(2));
    let bad = corrupt.id;
    store.insert(corrupt).await.unwrap();
    sqlx::query("UPDATE schedlock_triggers SET definition = '{}' WHERE id = $1")
        .bind(bad.to_string())
        .execute(&pool)
        .await
        .unwrap();
    let claims = store
        .claim_due_triggers(2, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.id, id);
    store.complete_trigger(claims[0].lease).await.unwrap();
    assert_eq!(
        store.history(bad, 0, 1).await.unwrap()[0].event.kind,
        EventKind::Quarantined
    );
    store.administer(bad, Command::Discard).await.unwrap();
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn compact_upgrade_preserves_registered_and_large_jobs() {
    let db = Database::empty().await;
    let migrations = sqlx::migrate!();
    sqlx::raw_sql(&migrations.migrations[0].sql)
        .execute(&db.pool)
        .await
        .unwrap();
    let key = ScheduleKey::new("upgrade", "test", "once").unwrap();
    let due = Utc::now() - Duration::from_secs(1);
    let job = Trigger::once("test", due);
    let id = job.id;
    db.store
        .register_once(&key, &Route::default(), job.clone())
        .await
        .unwrap();
    sqlx::raw_sql(&migrations.migrations[1].sql)
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        db.store
            .register_once(&key, &Route::default(), job)
            .await
            .unwrap(),
        id
    );
    let payload: String = (0..256).map(|_| Uuid::new_v4().to_string()).collect();
    let large = Trigger::once("test", due).payload(payload.clone());
    let large_id = large.id;
    db.store.insert(large).await.unwrap();
    let claims = db
        .store
        .claim_due_triggers(2, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(claims.len(), 2);
    for claim in claims {
        db.store.complete_trigger(claim.lease).await.unwrap();
    }
    let record = db.store.get(large_id).await.unwrap().unwrap();
    assert_eq!(record.trigger.payload, payload);
    assert_eq!(record.state, State::Completed);
}
