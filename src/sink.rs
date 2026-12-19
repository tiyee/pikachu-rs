use std::{
    collections::HashMap,
    fmt::Write,
    io::{self, Read},
    sync::{
        atomic::Ordering::{Acquire, Relaxed},
        Arc,
    },
    thread,
};

use anyhow::{anyhow, bail, ensure, Context, Result};
use chrono::Utc;
use mysql_canal::{
    engine::checkpoint::State, CommittedTransaction, OwnedChange, OwnedFieldImage, PrimaryKey,
    RowOperation,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::{
    config::{DispatcherConfig, Task},
    metrics::Metrics,
};

struct Job {
    task: Arc<Task>,
    body: Arc<[u8]>,
    key: String,
}

pub struct Dispatcher {
    routes: HashMap<String, Vec<Arc<Task>>>,
    jobs: flume::WeakSender<Job>,
    metrics: Arc<Metrics>,
}

// The supervisor owns the sender keeping the queue open. While MySQL is
// idle in a blocking socket read, shutdown can still close and drain the queue.
pub struct Workers {
    jobs: flume::Sender<Job>,
    handles: Vec<thread::JoinHandle<()>>,
}

impl Workers {
    pub fn finish(self) -> Result<()> {
        drop(self.jobs);
        for handle in self.handles {
            handle
                .join()
                .map_err(|_| anyhow!("webhook worker panicked"))?;
        }
        Ok(())
    }
}

impl Dispatcher {
    pub fn new(
        config: &DispatcherConfig,
        tasks: Vec<Task>,
        metrics: Arc<Metrics>,
    ) -> Result<(Self, Workers)> {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .user_agent(concat!("pikachu-rs/", env!("CARGO_PKG_VERSION")))
            .http_status_as_error(false)
            .max_redirects(0)
            .proxy(None)
            .timeout_global(Some(config.timeout))
            .max_idle_connections(config.max_idle_conns)
            .max_idle_age(config.idle_conn_timeout)
            .build()
            .into();

        let (jobs, receiver) = flume::bounded::<Job>(config.queue_size);
        let mut handles = Vec::with_capacity(config.worker_count);
        for index in 0..config.worker_count {
            let receiver = receiver.clone();
            let agent = agent.clone();
            let metrics = Arc::clone(&metrics);
            let config = config.clone();
            let handle = thread::Builder::new()
                .name(format!("webhook-{index}"))
                .spawn(move || {
                    for job in receiver {
                        metrics.queue_depth.fetch_sub(1, Relaxed);
                        metrics.in_flight.fetch_add(1, Relaxed);
                        let outcome = deliver(&agent, &job, &config, &metrics);
                        metrics.in_flight.fetch_sub(1, Relaxed);
                        match outcome {
                            Ok(()) => {
                                metrics.events_succeeded.fetch_add(1, Relaxed);
                            }
                            Err(error) => {
                                metrics.events_failed.fetch_add(1, Relaxed);
                                eprintln!(
                                    "webhook failed for task={} table={}: {error}",
                                    job.task.task_id, job.task.table_name
                                );
                            }
                        }
                    }
                })
                .context("start webhook worker")?;
            handles.push(handle);
        }
        let mut routes = HashMap::<String, Vec<Arc<Task>>>::new();
        for task in tasks {
            routes
                .entry(task.table_name.clone())
                .or_default()
                .push(Arc::new(task));
        }
        Ok((
            Self {
                routes,
                jobs: jobs.downgrade(),
                metrics,
            },
            Workers { jobs, handles },
        ))
    }

    pub fn dispatch(&self, tx: CommittedTransaction<'_>) -> Result<()> {
        let Some(jobs) = self.jobs.upgrade() else {
            return Ok(());
        };
        for (index, change) in tx.changes.iter().enumerate() {
            let Some(tasks) = self.routes.get(&change.table.table) else {
                continue;
            };
            let mut matched = tasks
                .iter()
                .filter(|task| task.events.contains(&change.operation))
                .peekable();
            if matched.peek().is_none() {
                continue;
            }
            self.metrics.event_received();
            let body: Arc<[u8]> = serde_json::to_vec(&payload(change)?)?.into();
            for task in matched {
                if self.metrics.stopping.load(Acquire) {
                    return Ok(());
                }
                let job = Job {
                    key: idempotency_key(tx.checkpoint, index, &task.task_id),
                    body: Arc::clone(&body),
                    task: Arc::clone(task),
                };
                self.metrics.queue_depth.fetch_add(1, Relaxed);
                if jobs.send(job).is_err() {
                    self.metrics.queue_depth.fetch_sub(1, Relaxed);
                    bail!("webhook workers stopped");
                }
                self.metrics.events_queued.fetch_add(1, Relaxed);
            }
        }
        Ok(())
    }
}

fn idempotency_key(state: &State, row_index: usize, task_id: &str) -> String {
    let mut hash = Sha256::new();
    for part in [&state.source_id, &state.source_uuid, &state.file, task_id] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.update(state.position.to_be_bytes());
    hash.update((row_index as u64).to_be_bytes());
    let digest = hash.finalize();
    let mut key = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(key, "{byte:02x}").expect("writing to a String cannot fail");
    }
    key
}

fn deliver(
    agent: &ureq::Agent,
    job: &Job,
    config: &DispatcherConfig,
    metrics: &Metrics,
) -> Result<()> {
    let mut delay = config.retry_base_delay;
    let mut retries = 0;
    loop {
        let result = post(agent, job);
        if result.is_ok() || retries == config.max_retries {
            return result;
        }
        delay = delay.saturating_mul(2).min(config.retry_max_delay);
        thread::sleep(delay);
        retries += 1;
        metrics.webhook_retries.fetch_add(1, Relaxed);
    }
}

fn post(agent: &ureq::Agent, job: &Job) -> Result<()> {
    let response = agent
        .post(job.task.callback_url.as_str())
        .header("Content-Type", "application/json")
        .header("Idempotency-Key", job.key.as_str())
        .send(job.body.as_ref())
        .map_err(|error| match error {
            ureq::Error::Timeout(stage) => anyhow!("request timeout during {stage}"),
            ureq::Error::HostNotFound => anyhow!("webhook host not found"),
            ureq::Error::Io(cause) => anyhow!("connection error ({})", cause.kind()),
            ureq::Error::Tls(_) | ureq::Error::Rustls(_) => anyhow!("webhook TLS handshake failed"),
            // Some transport errors contain the full URI (including query credentials).
            _ => anyhow!("webhook HTTP request failed"),
        })?;
    let status = response.status();
    // Let small responses return their connection to the pool without buffering
    // arbitrary callback response bodies. The status is the acknowledgement.
    let _ = io::copy(
        &mut response.into_body().into_reader().take(64 * 1024),
        &mut io::sink(),
    );
    ensure!(status.is_success(), "webhook returned HTTP {status}");
    Ok(())
}

fn payload(change: &OwnedChange) -> Result<Value> {
    let primary_id = match &change.pk {
        PrimaryKey::Signed(value) => Value::from(*value),
        PrimaryKey::Unsigned(value) => Value::from(*value),
        PrimaryKey::Text(value) => Value::from(value.as_ref()),
        PrimaryKey::Decimal(value) => Value::from(value.as_str()),
        PrimaryKey::Composite(_) => bail!("webhooks require a single-column primary key"),
    };
    let mut body = json!({
        "event": change.operation,
        "table": change.table.table,
        "primary_id": primary_id,
        "timestamp": Utc::now().to_rfc3339(),
    });
    match &change.fields {
        RowOperation::Insert { after } => body["data"] = image(after)?,
        RowOperation::Delete { before } => body["data"] = image(before)?,
        RowOperation::Update { before, after } => {
            body["old_data"] = image(before)?;
            body["new_data"] = image(after)?;
        }
    }
    Ok(body)
}

fn image(image: &OwnedFieldImage) -> Result<Value> {
    let mut values = Map::new();
    for field in image.fields() {
        let field = field?;
        // Reuse canal's metadata-aware scalar conversion (signedness, charset,
        // exact decimals, binary). Its public Field serializer wraps that value.
        let mut encoded = serde_json::to_value(field)?;
        let scalar = encoded
            .get_mut("value")
            .context("missing canal field value")?
            .take();
        values.insert(field.column.name.clone(), scalar);
    }
    Ok(Value::Object(values))
}

#[cfg(test)]
mod tests;
