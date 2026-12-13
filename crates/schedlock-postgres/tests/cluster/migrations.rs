use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Docker"]
async fn upgrade_from_each_schema() {
    for version in 1..sqlx::migrate!().migrations.len() {
        eprintln!("Upgrading from migration {version:04}");
        let db = Database::empty().await;
        let store = db.store;
        let pool = db.pool;
        let mut original = sqlx::migrate!();
        original.migrations.to_mut().truncate(version);
        original.run(&pool).await.unwrap();
        let due = Utc::now() - chrono::Duration::minutes(1);
        let old = Trigger::once("legacy", due).payload("legacy");
        let legacy_id = old.id;
        store.insert(old).await.unwrap();
        let recurring = Trigger::interval("legacy-replay", due, Duration::from_secs(3600));
        let replay_id = recurring.id;
        store.insert(recurring).await.unwrap();
        sqlx::query(
            "UPDATE schedlock_triggers SET state = 'DeadLetter', resume_at = NULL WHERE id = $1",
        )
        .bind(replay_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        store.migrate().await.unwrap();
        store.migrate().await.unwrap();
        let upgraded = store.get(legacy_id).await.unwrap().unwrap();
        assert_eq!(upgraded.trigger.payload, "legacy");
        assert_eq!(upgraded.state, State::Pending);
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
        assert_eq!(claims[0].job.id, legacy_id);
        store.complete_trigger(claims[0].lease).await.unwrap();
        assert_eq!(
            store.history(bad, 0, 1).await.unwrap()[0].event.kind,
            EventKind::Quarantined
        );
        store.administer(bad, Command::Discard).await.unwrap();
        store.administer(replay_id, Command::Replay).await.unwrap();
        let replay = store
            .claim_due_triggers(1, Duration::from_secs(10))
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(replay.job.id, replay_id);
        store.complete_trigger(replay.lease).await.unwrap();
        let resumed = store.get(replay_id).await.unwrap().unwrap();
        assert_eq!(resumed.state, State::Pending);
        assert_eq!(
            resumed.scheduled_at,
            replay.job.scheduled_at + Duration::from_secs(3600)
        );
        store.administer(replay_id, Command::Cancel).await.unwrap();
    }
}
