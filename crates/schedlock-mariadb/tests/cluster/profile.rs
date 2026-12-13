//! Measure the server work of an actual claim on a dedicated session, away
//! from the sustained load. Do not include setup or driver time in CPU totals.
use super::*;
use sqlx::Row;
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "isolated CPU profile, requires Docker"]
async fn measure() {
    let db = Database::ready().await;
    sqlx::raw_sql(schedlock_mariadb::THROUGHPUT_PROFILE)
        .execute(&db.pool)
        .await
        .unwrap();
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
            } else if query.starts_with("UPDATE schedlock_triggers") {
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
}
