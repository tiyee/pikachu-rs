mod config;
mod metrics;
mod sink;
mod source;

use anyhow::{bail, ensure, Context, Result};
use config::Config;
use metrics::Metrics;
use mysql_canal::{
    engine::checkpoint::State, sink::TransactionSink, CommittedTransaction, OwnedChange,
};
use sink::Dispatcher;
use std::{
    env, future,
    path::PathBuf,
    process::ExitCode,
    sync::{atomic::Ordering, Arc},
    thread,
};
use tokio::{net::TcpListener, signal, sync::oneshot, time};

const USAGE: &str = "pikachu-rs [run|check|validate] [--config FILE] [--tasks FILE]
  run       Start at the current MySQL position (default)
  check     Check the MySQL source and subscribed tables
  validate  Validate configuration without connecting
  --config  Main YAML file (CONFIG_PATH, default config.yaml)
  --tasks   Task YAML file (TASKS_PATH, default tasks.yaml)
  --version Print the binary version";

#[derive(Default, PartialEq, Eq)]
enum Command {
    #[default]
    Run,
    Check,
    Validate,
    Help,
    Version,
}

struct Options {
    command: Command,
    config: PathBuf,
    tasks: PathBuf,
}

impl Options {
    fn parse() -> Result<Self> {
        let path = |key, default| {
            env::var_os(key)
                .filter(|v| !v.is_empty())
                .map_or_else(|| PathBuf::from(default), PathBuf::from)
        };
        let mut config = path("CONFIG_PATH", "config.yaml");
        let mut tasks = path("TASKS_PATH", "tasks.yaml");
        let mut command = None;
        let mut args = env::args_os().skip(1);
        while let Some(arg) = args.next() {
            let word = arg.to_str().context("invalid CLI argument")?;
            match word {
                "--config" | "-config" => {
                    config = args.next().context("--config requires a path")?.into()
                }
                "--tasks" | "-tasks" => {
                    tasks = args.next().context("--tasks requires a path")?.into()
                }
                cmd => {
                    let action = match cmd {
                        "run" => Command::Run,
                        "check" => Command::Check,
                        "validate" => Command::Validate,
                        "--version" | "-version" | "-V" => Command::Version,
                        "--help" | "-h" => Command::Help,
                        _ => bail!("unknown argument {cmd}; use --help for usage"),
                    };
                    ensure!(
                        command.replace(action).is_none(),
                        "specify only one command"
                    );
                }
            }
        }
        Ok(Self {
            command: command.unwrap_or_default(),
            config,
            tasks,
        })
    }
}

impl TransactionSink for Dispatcher {
    fn commit(
        &self,
        source_id: &str,
        checkpoint: &State,
        changes: &[OwnedChange],
    ) -> mysql_canal::Result<()> {
        self.dispatch(CommittedTransaction {
            source_id,
            checkpoint,
            changes,
        })
        .map_err(|e| mysql_canal::Error::Sink(format!("{e:#}")))
    }
}

async fn run(config: Config) -> Result<()> {
    let metrics = Arc::new(Metrics::default());
    let shutdown_timeout = config.dispatcher.shutdown_timeout;
    let listener = if config.server.enabled {
        Some(
            TcpListener::bind((config.server.bind, config.server.port))
                .await
                .context("bind health server")?,
        )
    } else {
        None
    };
    let health = Arc::clone(&metrics);
    let task_count = config.tasks.len();
    let path = config.server.path;
    let health_server = async move {
        match listener {
            Some(listener) => axum::serve(listener, health.router(&path, task_count)).await,
            None => future::pending().await,
        }
    };
    // Install handlers before the replication thread can acquire the initialization lock.
    #[cfg(unix)]
    let shutdown = {
        let mut term = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        let mut int = signal::unix::signal(signal::unix::SignalKind::interrupt())?;
        async move {
            tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} };
            Ok::<_, std::io::Error>(())
        }
    };
    #[cfg(not(unix))]
    let shutdown = signal::ctrl_c();

    let (sink, workers) = Dispatcher::new(
        &config.dispatcher,
        config.tasks.clone(),
        Arc::clone(&metrics),
    )?;
    metrics.dispatcher_running.store(true, Ordering::Release);
    let (done, result) = oneshot::channel();
    let worker = Arc::clone(&metrics);
    thread::Builder::new()
        .name("mysql-cdc".into())
        .spawn(move || {
            let outcome = source::run(&config.database, &config.tasks, worker, &sink);
            let _ = done.send(outcome);
        })
        .context("start replication thread")?;
    let reason = tokio::select! {
        result = result => result.context("replication thread terminated").and_then(|r| r),
        result = shutdown => result.context("receive shutdown signal"),
        result = health_server => result.context("health server stopped"),
    };
    metrics.stopping.store(true, Ordering::Release);
    eprintln!("stopping replication; draining queued callbacks for up to {shutdown_timeout:?}");
    let (drained, drain_result) = oneshot::channel();
    thread::Builder::new()
        .name("webhook-shutdown".into())
        .spawn(move || {
            let _ = drained.send(workers.finish());
        })?;
    time::timeout(shutdown_timeout, drain_result)
        .await
        .context("webhook shutdown deadline reached")?
        .context("webhook shutdown thread terminated")??;
    metrics.dispatcher_running.store(false, Ordering::Release);
    reason
}

fn execute() -> Result<()> {
    let opts = Options::parse()?;
    match opts.command {
        Command::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Command::Version => {
            println!("pikachu-rs {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        _ => {}
    }
    let config = Config::load(&opts.config, &opts.tasks)?;
    match opts.command {
        Command::Validate => println!("configuration valid ({} tasks)", config.tasks.len()),
        Command::Check => {
            source::check(&config.database, &config.tasks)?;
            println!("MySQL source and subscribed tables validated (MINIMAL)");
        }
        Command::Run => {
            return tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(run(config));
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn main() -> ExitCode {
    // MySQL enables ring and ureq enables AWS-LC. Select one before either client uses TLS.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pikachu-rs: {error:#}");
            ExitCode::FAILURE
        }
    }
}
