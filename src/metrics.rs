use axum::{http::StatusCode, routing::get, Json, Router};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
pub struct Metrics {
    pub monitor_running: AtomicBool,
    pub dispatcher_running: AtomicBool,
    pub stopping: AtomicBool,
    pub queue_depth: AtomicUsize,
    pub in_flight: AtomicUsize,
    pub events_queued: AtomicU64,
    pub events_succeeded: AtomicU64,
    pub events_failed: AtomicU64,
    pub webhook_retries: AtomicU64,
    last_event_ms: AtomicI64,
}

impl Metrics {
    pub fn event_received(&self) {
        self.last_event_ms
            .store(Utc::now().timestamp_millis(), Ordering::Relaxed);
    }

    fn snapshot(&self) -> (StatusCode, Value) {
        let monitor = self.monitor_running.load(Ordering::Acquire);
        let dispatcher = self.dispatcher_running.load(Ordering::Acquire);
        let ready = monitor && dispatcher && !self.stopping.load(Ordering::Acquire);
        let ms = self.last_event_ms.load(Ordering::Relaxed);
        let last = DateTime::from_timestamp_millis(ms)
            .filter(|_| ms != 0)
            .map(|t| t.to_rfc3339());
        (
            if ready {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            json!({
                "status": if ready { "UP" } else { "DOWN" },
                "monitor_running": monitor, "dispatcher_running": dispatcher,
                "event_queue_size": self.queue_depth.load(Ordering::Relaxed),
                "last_event_time": last
            }),
        )
    }

    pub fn router(self: Arc<Self>, path: &str, tasks: usize) -> Router {
        let health = Arc::clone(&self);
        Router::new()
            .route(
                path,
                get(move || async move {
                    let (code, state) = health.snapshot();
                    (code, Json(state))
                }),
            )
            .route(
                "/metrics-json",
                get(move || async move {
                    let (_, mut state) = self.snapshot();
                    state["task_count"] = tasks.into();
                    state["in_flight"] = self.in_flight.load(Ordering::Relaxed).into();
                    state["events_queued"] = self.events_queued.load(Ordering::Relaxed).into();
                    state["events_succeeded"] =
                        self.events_succeeded.load(Ordering::Relaxed).into();
                    state["events_failed"] = self.events_failed.load(Ordering::Relaxed).into();
                    state["webhook_retries"] = self.webhook_retries.load(Ordering::Relaxed).into();
                    Json(state)
                }),
            )
    }
}
