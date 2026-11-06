use anyhow::{bail, ensure, Context, Result};
use mysql_canal::Operation;
use serde::Deserialize;
use std::{
    collections::HashSet,
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};
use url::Url;

pub struct Config {
    pub database: DatabaseConfig,
    pub dispatcher: DispatcherConfig,
    pub server: ServerConfig,
    pub tasks: Vec<Task>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    database: DatabaseConfig,
    #[serde(default)]
    dispatcher: DispatcherConfig,
    #[serde(default)]
    server: ServerConfig,
    callback_host: Option<String>,
    #[serde(default)]
    tasks: Vec<TaskFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    #[serde(default = "default_url_env")]
    pub url_env: String,
    pub database: String,
    pub server_id: u32,
    pub tls_ca: Option<PathBuf>,
    #[serde(default = "default_connect_timeout", with = "humantime_serde")]
    pub connect_timeout: Duration,
    #[serde(default = "default_read_timeout", with = "humantime_serde")]
    pub read_timeout: Duration,
    #[serde(default = "default_transaction_budget")]
    pub max_transaction_bytes: usize,
}

fn default_url_env() -> String {
    "MYSQL_URL".into()
}
fn default_connect_timeout() -> Duration {
    Duration::from_secs(10)
}
fn default_read_timeout() -> Duration {
    Duration::from_secs(90)
}
fn default_transaction_budget() -> usize {
    64 * 1024 * 1024
}

#[derive(Deserialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct DispatcherConfig {
    pub worker_count: usize,
    pub queue_size: usize,
    pub max_retries: usize,
    pub max_idle_conns: usize,
    #[serde(with = "humantime_serde")]
    pub timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub retry_base_delay: Duration,
    #[serde(with = "humantime_serde")]
    pub retry_max_delay: Duration,
    #[serde(with = "humantime_serde")]
    pub idle_conn_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub shutdown_timeout: Duration,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            worker_count: 20,
            queue_size: 1000,
            max_retries: 3,
            max_idle_conns: 20,
            timeout: Duration::from_secs(30),
            retry_base_delay: Duration::from_secs(5),
            retry_max_delay: Duration::from_secs(60),
            idle_conn_timeout: Duration::from_secs(90),
            shutdown_timeout: Duration::from_secs(40),
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub enabled: bool,
    pub bind: std::net::IpAddr,
    pub port: u16,
    pub path: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: std::net::Ipv4Addr::UNSPECIFIED.into(),
            port: 8080,
            path: "/health".into(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskList {
    tasks: Vec<TaskFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskFile {
    task_id: String,
    #[serde(rename = "name")]
    _name: Option<String>,
    table_name: String,
    events: Vec<EventName>,
    callback_url: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum EventName {
    Insert,
    Update,
    Delete,
}

#[derive(Clone)]
pub struct Task {
    pub task_id: String,
    pub table_name: String,
    pub events: Vec<Operation>,
    pub callback_url: Url,
}

impl Config {
    pub fn load(config_path: &Path, tasks_path: &Path) -> Result<Self> {
        let yaml = fs::read_to_string(config_path)
            .with_context(|| format!("reading config {}", config_path.display()))?;
        let mut raw: ConfigFile = serde_yaml_ng::from_str(&yaml)
            .with_context(|| format!("invalid config {}", config_path.display()))?;
        match fs::read_to_string(tasks_path) {
            Ok(yaml) => {
                raw.tasks = serde_yaml_ng::from_str::<TaskList>(&yaml)
                    .with_context(|| format!("invalid tasks {}", tasks_path.display()))?
                    .tasks;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && !raw.tasks.is_empty() => {}
            Err(e) => {
                return Err(e).with_context(|| format!("reading tasks {}", tasks_path.display()))
            }
        }
        raw.validate(config_path)
    }
}

impl ConfigFile {
    fn validate(mut self, path: &Path) -> Result<Config> {
        let db = &mut self.database;
        ensure!(
            !db.database.trim().is_empty() && db.server_id != 0,
            "database.database and a nonzero database.server_id are required"
        );
        ensure!(
            !db.url_env.is_empty() && !db.url_env.contains(['=', '\0']),
            "invalid database.url_env"
        );
        // mysql-replication accepts whole seconds and requests a heartbeat every 30s.
        ensure!(
            db.connect_timeout.as_secs() > 0 && db.connect_timeout.subsec_nanos() == 0,
            "database.connect_timeout must be positive whole seconds"
        );
        ensure!(
            db.read_timeout.as_secs() > 30 && db.read_timeout.subsec_nanos() == 0,
            "database.read_timeout must be whole seconds greater than 30s"
        );
        ensure!(
            db.max_transaction_bytes > 0,
            "database.max_transaction_bytes must be positive"
        );
        if let Some(ca) = &mut db.tls_ca {
            ensure!(
                !ca.as_os_str().is_empty(),
                "database.tls_ca must be a file path"
            );
            if ca.is_relative() {
                *ca = path.parent().unwrap_or(Path::new(".")).join(&*ca);
            }
        }

        let d = &self.dispatcher;
        ensure!(
            (1..=1000).contains(&d.worker_count),
            "dispatcher.worker_count must be in 1..=1000"
        );
        ensure!(
            (1..=100_000).contains(&d.queue_size),
            "dispatcher.queue_size must be in 1..=100000"
        );
        ensure!(
            !d.timeout.is_zero() && !d.shutdown_timeout.is_zero() && !d.idle_conn_timeout.is_zero(),
            "dispatcher timeouts must be positive"
        );
        ensure!(
            d.max_retries == 0
                || (!d.retry_base_delay.is_zero() && d.retry_base_delay <= d.retry_max_delay),
            "retry delays must be positive with base <= max"
        );

        let s = &self.server;
        ensure!(
            s.port > 0
                && s.path.starts_with('/')
                && !s.path.starts_with("//")
                && !s.path.split('/').any(|part| part.starts_with(':'))
                && s.path != "/metrics-json"
                && !s.path.contains(['?', '#', '{', '}', '*', '\\'])
                && !s.path.chars().any(|c| c.is_whitespace() || c.is_control()),
            "invalid server port or health path"
        );

        let base = self
            .callback_host
            .as_deref()
            .map(callback_base)
            .transpose()?;
        ensure!(!self.tasks.is_empty(), "configure at least one task");
        let mut ids = HashSet::new();
        let mut tasks = Vec::with_capacity(self.tasks.len());
        for raw in self.tasks {
            ensure!(
                !raw.task_id.trim().is_empty() && ids.insert(raw.task_id.clone()),
                "empty or duplicate task_id"
            );
            ensure!(
                !raw.table_name.trim().is_empty() && !raw.events.is_empty(),
                "task {} requires a table and at least one event",
                raw.task_id
            );
            let callback_url = resolve_callback(base.as_ref(), &raw.callback_url)
                .with_context(|| format!("invalid callback_url for task {}", raw.task_id))?;
            let mut events = Vec::new();
            for e in raw.events {
                let op = match e {
                    EventName::Insert => Operation::Insert,
                    EventName::Update => Operation::Update,
                    EventName::Delete => Operation::Delete,
                };
                if !events.contains(&op) {
                    events.push(op);
                }
            }
            tasks.push(Task {
                task_id: raw.task_id,
                table_name: raw.table_name,
                events,
                callback_url,
            });
        }
        Ok(Config {
            database: self.database,
            dispatcher: self.dispatcher,
            server: self.server,
            tasks,
        })
    }
}

fn http_url(raw: &str) -> Result<Url> {
    ensure!(
        !raw.contains('\\') && !raw.chars().any(|c| c.is_whitespace() || c.is_control()),
        "invalid characters in URL"
    );
    let url = Url::parse(raw)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && raw.split_once("://").is_some_and(|(scheme, rest)| {
                scheme.eq_ignore_ascii_case(url.scheme())
                    && !rest.is_empty()
                    && !rest.starts_with('/')
            })
            && url.has_host()
            && url.port() != Some(0)
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "expected an HTTP(S) URL without userinfo or fragment"
    );
    Ok(url)
}

fn callback_base(raw: &str) -> Result<Url> {
    let url = http_url(raw).context("invalid callback_host")?;
    ensure!(
        url.query().is_none(),
        "callback_host cannot include a query"
    );
    Ok(url)
}

fn resolve_callback(base: Option<&Url>, raw: &str) -> Result<Url> {
    if raw.starts_with("//") {
        bail!("network-path callbacks are forbidden");
    }
    if raw.starts_with('/') {
        let base = base.context("relative callback requires callback_host")?;
        return http_url(&format!("{}{raw}", base.as_str().trim_end_matches('/')));
    }
    http_url(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = "database: { database: app, server_id: 7 }\ncallback_host: https://hooks.example/base\ntasks: [{ task_id: one, table_name: users, events: [update, update], callback_url: /users }]";

    #[test]
    fn validates_routing_and_replication_constraints() {
        let cfg =
            |s: &str| serde_yaml_ng::from_str::<ConfigFile>(s)?.validate(Path::new("config.yaml"));
        let result = cfg(CONFIG).unwrap();
        assert_eq!(
            result.tasks[0].callback_url.as_str(),
            "https://hooks.example/base/users"
        );
        assert_eq!(result.tasks[0].events, [Operation::Update]);
        assert!(cfg(&CONFIG.replace("server_id: 7", "server_id: 0")).is_err());
        assert!(cfg(&CONFIG.replace("server_id: 7", "server_id: 7, read_timeout: 30s")).is_err());
        for bad in [
            "//evil.test/path",
            "/\\evil.test",
            "ftp://evil.test",
            "http://u:p@evil.test",
            "relative",
            "http://evil.test:0/",
            "https:evil.test",
        ] {
            assert!(
                resolve_callback(Some(&result.tasks[0].callback_url), bad).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn external_tasks_take_precedence_and_errors_surface() {
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("config.yaml");
        let tasks = dir.path().join("tasks.yaml");
        fs::write(&main, CONFIG).unwrap();
        assert_eq!(Config::load(&main, &tasks).unwrap().tasks[0].task_id, "one");
        fs::write(
            &tasks,
            "tasks: [{ task_id: two, table_name: users, events: [insert], callback_url: /two }]",
        )
        .unwrap();
        assert_eq!(Config::load(&main, &tasks).unwrap().tasks[0].task_id, "two");
        fs::write(&tasks, "tasks: []").unwrap();
        assert!(Config::load(&main, &tasks).is_err());
        fs::write(&tasks, "tasks: []\nunknown: true").unwrap();
        assert!(Config::load(&main, &tasks).is_err());
        fs::write(&tasks, "tasks: []\n---\ntasks: []").unwrap();
        assert!(Config::load(&main, &tasks).is_err());
    }
}
