use super::*;
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode, Uri},
    response::IntoResponse,
    routing::any,
    Router,
};
use mysql_canal::{
    protocol::mysql::events::{parse_row_images, RowsEvent, TableMapEvent},
    ColumnMeta, Decoder, Minimal, Operation, TableMeta,
};
use std::sync::mpsc;
use std::{sync::atomic::AtomicUsize, time::Duration};

fn change(operation: Operation, row_images: &[u8]) -> OwnedChange {
    let columns = ["id", "score", "unused"]
        .into_iter()
        .map(|name| {
            let primary_key = name == "id";
            ColumnMeta {
                name: name.into(),
                data_type: "int".into(),
                column_type: "int".into(),
                nullable: !primary_key,
                primary_key,
                charset: None,
                octet_length: None,
                numeric_precision: None,
                numeric_scale: None,
                datetime_precision: None,
                extra: String::new(),
            }
        })
        .collect();
    let mut decoder = Decoder::<Minimal>::new(vec![TableMeta {
        schema: "app".into(),
        table: "users".into(),
        columns,
        primary_key_order: vec![],
    }])
    .unwrap();
    // Three MYSQL_TYPE_LONG columns, zero type metadata bytes, final two nullable.
    decoder
        .table_map_event(TableMapEvent::new(
            1,
            0,
            "app",
            "users",
            &[3, 3, 3, 3, 0, 0b110],
        ))
        .unwrap();
    let rows = RowsEvent::new(1, 0, operation, row_images, parse_row_images);
    let mut changes = Vec::new();
    decoder
        .rows_event(rows, |c| {
            changes.push(c.into_owned());
            Ok(())
        })
        .unwrap();
    assert_eq!(changes.len(), 1);
    changes.pop().unwrap()
}

#[test]
fn payload_preserves_sparse_images_nulls_and_key_changes() {
    // Before id=42. After id=43 and score=NULL. The third column is absent.
    let updated = change(
        Operation::Update,
        &[3, 1, 3, 0, 42, 0, 0, 0, 2, 43, 0, 0, 0],
    );
    let body = payload(&updated).unwrap();
    assert_eq!(body["event"], "update");
    assert_eq!(body["table"], "users");
    assert_eq!(body["primary_id"], 43);
    assert_eq!(body["old_data"], json!({"id": 42}));
    assert_eq!(body["new_data"], json!({"id": 43, "score": null}));
    assert!(body.get("data").is_none());
    chrono::DateTime::parse_from_rfc3339(body["timestamp"].as_str().unwrap()).unwrap();

    let inserted = change(
        Operation::Insert,
        &[3, 7, 2, 43, 0, 0, 0, 0xff, 0xff, 0xff, 0xff],
    );
    let body = payload(&inserted).unwrap();
    assert_eq!(body["data"], json!({"id": 43, "score": null, "unused": -1}));
    assert!(body.get("old_data").is_none());

    let deleted = change(Operation::Delete, &[3, 1, 0, 43, 0, 0, 0]);
    let body = payload(&deleted).unwrap();
    assert_eq!(body["data"], json!({"id": 43}));
    assert!(body.get("new_data").is_none());
}

#[tokio::test]
async fn retries_without_redirecting_fans_out_and_continues_after_exhaustion() {
    let (record, records) = mpsc::channel();
    let counter = Arc::new(AtomicUsize::new(0));
    let app = Router::new().fallback(any(move |uri: Uri, headers: HeaderMap, body: Bytes| {
        let record = record.clone();
        let counter = Arc::clone(&counter);
        async move {
            record
                .send((uri.path().to_string(), headers, body))
                .unwrap();
            match uri.path() {
                "/retry" if counter.fetch_add(1, Relaxed) == 0 => (
                    StatusCode::TEMPORARY_REDIRECT,
                    [("location", "/unexpected")],
                )
                    .into_response(),
                "/retry" => StatusCode::NO_CONTENT.into_response(),
                "/fail" => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                _ => StatusCode::OK.into_response(),
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let metrics = Arc::new(Metrics::default());
    let worker_metrics = Arc::clone(&metrics);
    tokio::task::spawn_blocking(move || {
        let config = DispatcherConfig {
            worker_count: 1,
            queue_size: 1,
            max_retries: 1,
            retry_base_delay: Duration::from_millis(1),
            retry_max_delay: Duration::from_millis(8),
            ..Default::default()
        };
        let task = |id: &str, op| Task {
            callback_url: format!("http://{addr}/{id}").parse().unwrap(),
            task_id: id.into(),
            table_name: "users".into(),
            events: vec![op],
        };
        let (dispatcher, workers) = Dispatcher::new(
            &config,
            vec![
                task("fail", Operation::Update),
                task("retry", Operation::Update),
                task("ignored", Operation::Delete),
            ],
            worker_metrics,
        )
        .unwrap();
        let changes = [change(Operation::Update, &[3, 1, 2, 0, 42, 0, 0, 0, 1])];
        let checkpoint = State {
            version: 1,
            source_uuid: "uuid".into(),
            source_id: "app".into(),
            source_plugin: "mysql".into(),
            file: "binlog.000001".into(),
            position: 512,
            tables: vec![],
        };
        let tx = CommittedTransaction {
            source_id: "app",
            changes: &changes,
            checkpoint: &checkpoint,
        };
        dispatcher.dispatch(tx).unwrap();
        workers.finish().unwrap();
        assert_ne!(
            idempotency_key(&checkpoint, 1, "retry"),
            idempotency_key(&checkpoint, 0, "retry")
        );
    })
    .await
    .unwrap();

    let requests: Vec<_> = records.try_iter().collect();
    assert_eq!(
        requests.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
        ["/fail", "/fail", "/retry", "/retry"]
    );
    let key = |i: usize| requests[i].1["idempotency-key"].to_str().unwrap();
    assert_ne!(key(0), key(2));
    assert_eq!(key(0), key(1));
    assert_eq!(key(2), key(3));
    assert_eq!(
        key(0),
        "3d085dfb707784a74a9b48cd1b4bd8c3e142188bcf2d844a95c7b125822304ae"
    );
    assert!(requests
        .iter()
        .all(|r| r.2 == requests[0].2 && r.1["content-type"] == "application/json"));
    assert_eq!(metrics.events_queued.load(Relaxed), 2);
    assert_eq!(metrics.events_failed.load(Relaxed), 1);
    assert_eq!(metrics.events_succeeded.load(Relaxed), 1);
    assert_eq!(metrics.webhook_retries.load(Relaxed), 2);
    assert_eq!(metrics.in_flight.load(Relaxed), 0);
    assert_eq!(metrics.queue_depth.load(Relaxed), 0);
    server.abort();
}
