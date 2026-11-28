#![cfg(feature = "opentelemetry")]
use opentelemetry::{
    global,
    trace::{Status, TraceContextExt},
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
    store
        .insert(Trigger::once("work", Utc::now()))
        .await
        .unwrap();
    let mut scheduler = Scheduler::new(store, Config::default()).unwrap();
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
    scheduler.run(stop).await.unwrap();
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "schedlock.execute");
    assert_eq!(spans[0].status, Status::Ok);
}
