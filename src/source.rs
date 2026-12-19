use std::{
    collections::BTreeSet,
    sync::{atomic::Ordering, Arc},
};

use anyhow::{bail, ensure, Context, Result};
use mysql_canal::{
    config::{Config, ReplicationConfig, RowImageMode, SourceConfig, WhitelistTable},
    engine::Processor,
    protocol::mysql::version::VersionRegistry,
    sink::TransactionSink,
    source::{MysqlSource, SourcePlugin},
    TableMeta,
};

use crate::{
    config::{DatabaseConfig, Task},
    metrics::Metrics,
};

fn source_config(db: &DatabaseConfig, tasks: &[Task]) -> Result<Config> {
    let mut replication = ReplicationConfig::new(&db.url_env, db.server_id);
    replication.row_image = RowImageMode::Minimal;
    replication.tls_ca = db.tls_ca.clone();
    replication.connect_timeout_secs = db.connect_timeout.as_secs();
    replication.read_timeout_secs = db.read_timeout.as_secs();

    // Multiple webhooks can subscribe to the same table. Canal needs one whitelist entry.
    let tables = tasks
        .iter()
        .map(|task| task.table_name.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|table| WhitelistTable {
            schema: db.database.clone(),
            table: table.to_owned(),
        })
        .collect();
    let config = Config {
        source: SourceConfig {
            plugin: "mysql".into(),
            adapter: None,
        },
        replication,
        tables,
        // SourceSession does not use this field. Processor receives None below.
        state_file: Default::default(),
        max_transaction_bytes: db.max_transaction_bytes,
    };
    config.validate()?;
    Ok(config)
}

// Canal 3 accepts composite keys, but the webhook contract requires a scalar primary_id.
fn check_primary_keys(tables: &[TableMeta]) -> Result<()> {
    for table in tables {
        let count = table
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .count();
        ensure!(
            count == 1,
            "{}.{} requires exactly one primary-key column; found {count}",
            table.schema,
            table.table
        );
    }
    Ok(())
}

pub fn check(db: &DatabaseConfig, tasks: &[Task]) -> Result<()> {
    let config = source_config(db, tasks)?;
    let mut session = MysqlSource.connect(&config, &VersionRegistry::default())?;
    check_primary_keys(&session.load_tables(&config)?)
}

pub fn run(
    db: &DatabaseConfig,
    tasks: &[Task],
    metrics: Arc<Metrics>,
    sink: &dyn TransactionSink,
) -> Result<()> {
    let config = source_config(db, tasks)?;
    let versions = VersionRegistry::default();
    let mut session = MysqlSource.connect(&config, &versions)?;
    if metrics.stopping.load(Ordering::Acquire) {
        return Ok(());
    }

    // Capture the current committed position and matching schema under the same
    // brief global read lock on every startup. There is no on-disk resume path.
    let state = session
        .initialize(&db.database, &config)
        .context("capture current MySQL binlog position")?;
    check_primary_keys(&state.tables)?;
    eprintln!(
        "subscribing to {} from current position {}:{} (MINIMAL)",
        db.database, state.file, state.position
    );
    let mut processor = Processor::new(
        state,
        None,
        config.max_transaction_bytes,
        versions,
        None,
        RowImageMode::Minimal,
    )?;
    let mut stream = session.start(&config, processor.state(), false)?;
    let result = (|| -> Result<()> {
        while !metrics.stopping.load(Ordering::Acquire) {
            let event = stream.next_event()?;
            if metrics.stopping.load(Ordering::Acquire) {
                break;
            }
            let Some(event) = event else {
                processor.finish()?;
                bail!("MySQL replication stream ended unexpectedly");
            };
            // The driver receives COM_BINLOG_DUMP authorization errors on first read.
            metrics.monitor_running.store(true, Ordering::Release);
            processor.process(event, sink)?;
        }
        Ok(())
    })();
    metrics.monitor_running.store(false, Ordering::Release);
    result
}
