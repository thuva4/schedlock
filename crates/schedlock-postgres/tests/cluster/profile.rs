//! Compare PostgreSQL’s default fillfactor with the shipped schema on isolated clusters.
//! The WAL position covers every write, including both history events.
use super::*;

const BATCH: u32 = 128;
const BATCHES: i64 = 64;

async fn wal_position(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "isolated WAL profile, requires Docker"]
async fn measure() {
    println!(
        "profile,layout,jobs,wal_bytes,wal_bytes_per_job,trigger_table_bytes,trigger_index_bytes"
    );
    // The sustained workload is highly compressible. Also compare the same
    // 1 KiB of hex data across layouts to exercise out-of-line storage.
    let hex: String = (0..32)
        .map(|_| Uuid::new_v4().simple().to_string())
        .collect();
    let repeated = "x".repeat(1024);
    for (layout, payload) in [
        ("postgres_default", &repeated),
        ("initial", &repeated),
        ("schedlock", &repeated),
        ("initial_hex", &hex),
        ("schedlock_hex", &hex),
    ] {
        let db = Database::ready().await;
        if !layout.starts_with("schedlock") {
            sqlx::raw_sql(
                "ALTER TABLE schedlock_triggers RESET (toast_tuple_target);
                 DROP INDEX schedlock_registered;
                 CREATE UNIQUE INDEX full_registration ON schedlock_triggers (registration)",
            )
            .execute(&db.pool)
            .await
            .unwrap();
        }
        if layout == "postgres_default" {
            sqlx::query("ALTER TABLE schedlock_triggers RESET (fillfactor)")
                .execute(&db.pool)
                .await
                .unwrap();
        }
        let before = wal_position(&db.pool).await;
        let due = Utc::now() - Duration::from_secs(1);
        for _ in 0..BATCHES {
            let jobs = (0..BATCH)
                .map(|_| Trigger::once("profile", due).payload(payload.clone()))
                .collect();
            db.store
                .insert_batch(&Route::default(), jobs)
                .await
                .unwrap();
        }
        for _ in 0..BATCHES {
            let claims = db
                .store
                .claim_due_triggers(BATCH, Duration::from_secs(60))
                .await
                .unwrap();
            assert_eq!(claims.len(), BATCH as usize);
            let leases: Vec<_> = claims.iter().map(|c| c.lease).collect();
            let results = db.store.complete_batch(&leases).await.unwrap();
            assert_eq!(results.len(), leases.len());
            for result in results {
                result.unwrap();
            }
        }
        let wal = wal_position(&db.pool).await - before;
        let jobs = i64::from(BATCH) * BATCHES;
        let (completed, events, heap, indexes): (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT count(*), (SELECT count(*) FROM schedlock_history),
                    pg_table_size('schedlock_triggers'), pg_indexes_size('schedlock_triggers')
             FROM schedlock_triggers WHERE state = 'Completed'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!((completed, events), (jobs, jobs * 2));
        println!(
            "profile,{layout},{jobs},{wal},{},{heap},{indexes}",
            wal / jobs
        );
    }
}
