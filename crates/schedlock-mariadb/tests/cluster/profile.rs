//! Measure the server work of an actual claim on a dedicated session, away
//! from the sustained load. Do not include setup or driver time in CPU totals.
use super::*;
use sqlx::Row;
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "isolated CPU profile, requires Docker"]
async fn measure() {
    let db = Database::ready().await;
    println!("profile,batch,statement,samples,mean_cpu_us,mean_elapsed_us");
    for size in [32, 128] {
        // Session profiling includes all statements on this connection. Prepare
        // the rows and warm up the claim before enabling the profiler.
        let pool = MariaDbStore::pool_options()
            .max_connections(1)
            .connect(&db.url)
            .await
            .unwrap();
        let store = MariaDbStore::new(pool.clone());
        let route = Route::default();
        let due = Utc::now() - Duration::from_secs(1);
        let mut totals = BTreeMap::new();
        for _ in 0..11 {
            let jobs = (0..size)
                .map(|_| Trigger::once("profile", due).payload("x".repeat(1024)))
                .collect();
            store.insert_batch(&route, jobs).await.unwrap();
        }
        store
            .claim_due_triggers(size, Duration::from_secs(120))
            .await
            .unwrap();
        sqlx::raw_sql("SET profiling_history_size=100, profiling=1")
            .execute(&pool)
            .await
            .unwrap();
        for _ in 0..10 {
            let claims = store
                .claim_due_triggers(size, Duration::from_secs(60))
                .await
                .unwrap();
            assert_eq!(claims.len(), size as usize);
        }
        sqlx::raw_sql("SET profiling=0")
            .execute(&pool)
            .await
            .unwrap();
        let summaries = sqlx::raw_sql("SHOW PROFILES")
            .fetch_all(&pool)
            .await
            .unwrap();
        let times: Vec<(i64, i64, i64)> = sqlx::query_as(
            "SELECT CAST(QUERY_ID AS SIGNED),
                    CAST(SUM(CPU_USER+CPU_SYSTEM)*1000000 AS SIGNED),
                    CAST(SUM(DURATION)*1000000 AS SIGNED)
             FROM information_schema.PROFILING GROUP BY QUERY_ID",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for row in summaries {
            let id: i64 = row.get_unchecked::<String, _>("Query_ID").parse().unwrap();
            let query: String = row.get_unchecked("Query");
            let stage = if query.starts_with("SELECT ") && query.contains("schedlock_triggers") {
                "select"
            } else if query.starts_with("UPDATE ") && query.contains("schedlock_triggers") {
                "lease"
            } else if query.starts_with("INSERT INTO schedlock_history") {
                "history"
            } else if query.starts_with("COMMIT") {
                "commit"
            } else {
                continue;
            };
            let (_, cpu, elapsed) = times.iter().find(|t| t.0 == id).unwrap();

            let entry = totals.entry(stage).or_insert((0, 0, 0));
            entry.0 += 1;
            entry.1 += cpu;
            entry.2 += elapsed;
        }
        pool.close().await;
        for stage in ["select", "lease", "history", "commit"] {
            let (count, cpu, elapsed) = totals[stage];
            assert_eq!(count, 10);
            println!(
                "profile,{size},{stage},{count},{},{}",
                cpu / count,
                elapsed / count
            );
        }
    }
    compare_uuid_storage().await;
}

// Use a disposable copy of the real trigger indexes. Both layouts read the
// same jobs and use the production JSON_TABLE lease update with unique tokens.
// Measure conversion overhead too. Never change the production UUID encoding.
async fn compare_uuid_storage() {
    let db = Database::ready().await;
    let due = Utc::now() - Duration::from_secs(1);
    for _ in 0..33 {
        let jobs = (0..128)
            .map(|_| Trigger::once("uuid", due).payload("x".repeat(1024)))
            .collect();
        db.store
            .insert_batch(&Route::default(), jobs)
            .await
            .unwrap();
    }
    println!("uuid,layout,round,batches,jobs,select_us_per_batch,lease_us_per_batch");
    for (round, binary) in [false, true, true, false].into_iter().enumerate() {
        sqlx::raw_sql(
            "DROP TABLE IF EXISTS uuid_jobs; CREATE TABLE uuid_jobs LIKE schedlock_triggers",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        if binary {
            sqlx::query("ALTER TABLE uuid_jobs MODIFY id BINARY(16) NOT NULL")
                .execute(&db.pool)
                .await
                .unwrap();
        }
        let mut seed = sqlx::QueryBuilder::new(
            "INSERT INTO uuid_jobs (id,definition,state,scheduled_at,available_at)
             SELECT ",
        );
        seed.push(if binary {
            "UNHEX(REPLACE(id,'-',''))"
        } else {
            "id"
        })
        .push(",definition,state,scheduled_at,available_at FROM schedlock_triggers ORDER BY id")
        .build()
        .execute(&db.pool)
        .await
        .unwrap();
        let mut select_us = 0;
        let mut lease_us = 0;
        for batch in 0..33 {
            let mut tx = db.pool.begin().await.unwrap();
            let start = std::time::Instant::now();
            let rows = sqlx::query(
                "SELECT id, definition, state, scheduled_at, available_at, resume_at,
                        lease_id, locked_until, retries, last_error
                 FROM uuid_jobs FORCE INDEX (schedlock_revision)
                 WHERE queue_name='default' AND partition_id=0 AND min_revision=1
                   AND priority IN (0,1,2,3) AND due_at<=UTC_TIMESTAMP(6)
                 ORDER BY priority,due_at,id LIMIT 128 FOR UPDATE SKIP LOCKED",
            )
            .fetch_all(&mut *tx)
            .await
            .unwrap();
            assert_eq!(rows.len(), 128);
            let mut tokens = Vec::with_capacity(128);
            for row in rows {
                let id = if binary {
                    Uuid::from_slice(&row.get::<Vec<u8>, _>("id")).unwrap()
                } else {
                    Uuid::parse_str(&row.get::<String, _>("id")).unwrap()
                };
                tokens.push((id, Uuid::new_v4()));
            }
            let selected = start.elapsed();
            let start = std::time::Instant::now();
            let mut update = sqlx::QueryBuilder::new("UPDATE JSON_TABLE(");
            let result = update
                .push_bind(sqlx::types::Json(tokens))
                .push(
                    ", '$[*]' COLUMNS (
                        job_id VARCHAR(36) CHARACTER SET ascii PATH '$[0]',
                        token VARCHAR(36) CHARACTER SET ascii PATH '$[1]'
                     )) AS leases STRAIGHT_JOIN uuid_jobs AS t FORCE INDEX (PRIMARY)
                     ON t.id=",
                )
                .push(if binary {
                    "UNHEX(REPLACE(leases.job_id,'-',''))"
                } else {
                    "leases.job_id"
                })
                .push(
                    " SET t.state='Running', t.lease_owner='uuid',
                      t.locked_until=UTC_TIMESTAMP(6)+INTERVAL 5 MINUTE, t.lease_id=leases.token",
                )
                .build()
                .execute(&mut *tx)
                .await
                .unwrap();
            let leased = start.elapsed();
            assert_eq!(result.rows_affected(), 128);
            tx.commit().await.unwrap();
            if batch > 0 {
                select_us += selected.as_micros();
                lease_us += leased.as_micros();
            }
        }
        let layout = if binary { "binary16" } else { "varchar36" };
        println!(
            "uuid,{layout},{round},32,4096,{},{}",
            select_us / 32,
            lease_us / 32
        );
    }
}
