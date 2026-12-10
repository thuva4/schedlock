#![cfg(feature = "opentelemetry")]
use opentelemetry::{
    global,
    trace::{Status, TraceContextExt, Tracer},
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use schedlock_core::*;
use std::sync::Arc;

#[tokio::test]
async fn exports_span_and_propagates_context() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    global::set_tracer_provider(provider.clone());
    let store = Arc::new(MemoryStore::default());
    let producer =
        opentelemetry::Context::current_with_span(global::tracer("test").start("producer"));
    let trigger = {
        let _guard = producer.clone().attach();
        Trigger::once("work", Utc::now() - chrono::Duration::milliseconds(25)).with_current_trace()
    };
    let trigger: Trigger = serde_json::from_value(serde_json::to_value(&trigger).unwrap()).unwrap();
    let trigger_id = trigger.id;
    let route = Route::new("otel-q", 3, 1).unwrap();
    store.declare_queue(&route, 0).await.unwrap();
    store.insert_batch(&route, vec![trigger]).await.unwrap();
    let mut scheduler = Scheduler::new(store, Config::default())
        .unwrap()
        .with_worker(Worker::new("otel-worker", route).unwrap());
    let stop = CancellationToken::new();
    let done = stop.clone();
    scheduler.register("work", move |_| {
        done.cancel();
        async {
            assert!(
                opentelemetry::Context::current()
                    .span()
                    .span_context()
                    .is_valid()
            );
            Ok(())
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), scheduler.run(stop))
        .await
        .unwrap()
        .unwrap();
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(
        spans[0].parent_span_id,
        producer.span().span_context().span_id()
    );
    assert_eq!(
        spans[0].span_context.trace_id(),
        producer.span().span_context().trace_id()
    );
    assert_eq!(spans[0].name, "schedlock.execute");
    assert_eq!(spans[0].status, Status::Ok);
    let attrs: std::collections::HashMap<_, _> = spans[0]
        .attributes
        .iter()
        .map(|kv| (kv.key.as_str(), kv.value.as_str()))
        .collect();
    assert_eq!(
        attrs.get("schedlock.job.id").map(|v| v.as_ref()),
        Some(trigger_id.to_string().as_str())
    );
    assert_eq!(
        attrs.get("schedlock.handler").map(|v| v.as_ref()),
        Some("work")
    );
    assert_eq!(
        attrs.get("schedlock.queue").map(|v| v.as_ref()),
        Some("otel-q")
    );
    assert_eq!(
        attrs.get("schedlock.partition").map(|v| v.as_ref()),
        Some("3")
    );
    assert_eq!(
        attrs.get("schedlock.retries").map(|v| v.as_ref()),
        Some("0")
    );
    assert!(attrs.contains_key("schedlock.scheduled_at"));
    assert!(attrs.contains_key("schedlock.start_lag_ms"));
    assert_eq!(
        attrs.get("schedlock.timeout").map(|v| v.as_ref()),
        Some("false")
    );
    assert_eq!(
        attrs.get("schedlock.outcome").map(|v| v.as_ref()),
        Some("succeeded")
    );
}
