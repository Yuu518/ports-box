mod accounting;
mod api;
mod config;
mod dns;
mod ledger;
mod panel;
mod pipe;
mod pool;
mod provider;
mod quota;
mod runtime;
mod state;
mod tcp;
mod udp;
mod volcengine;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};

use crate::accounting::{Engine, RemoteLimits};
use crate::config::Config;
use crate::ledger::Book;
use crate::panel::{Channels, ConfigEdit, Live, SaveError, Store};
use crate::runtime::Runtime;
use crate::state::StateDb;

#[derive(Parser)]
#[command(version, about = "Port forwarder with per-user traffic quotas")]
struct Args {
    /// Config file path (.json, or YAML with a .yaml/.yml extension)
    #[arg(short, long, default_value = "config.json")]
    config: PathBuf,

    /// Working directory to chdir into before loading anything
    #[arg(short, long)]
    dir: Option<PathBuf>,

    #[arg(long, help = "Do not watch the config file and reload it on change")]
    no_reload: bool,
}

fn main() -> ExitCode {
    let env_filter = || {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "ports_box=info".into())
    };
    // Under systemd, journald already prefixes every line with a timestamp.
    if std::env::var_os("JOURNAL_STREAM").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter())
            .with_target(false)
            .without_time()
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter())
            .with_target(false)
            .with_timer(tracing_subscriber::fmt::time::ChronoLocal::new(
                "%Y-%m-%d %H:%M:%S%.3f".into(),
            ))
            .init();
    }

    let args = Args::parse();
    if let Some(dir) = &args.dir
        && let Err(e) = std::env::set_current_dir(dir)
    {
        error!("cannot change to directory {}: {e}", dir.display());
        return ExitCode::FAILURE;
    }

    match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime")
        .block_on(run(args))
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
fn raise_nofile_limit() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0
        || limit.rlim_cur >= limit.rlim_max
    {
        return;
    }
    let raised = libc::rlimit {
        rlim_cur: limit.rlim_max,
        rlim_max: limit.rlim_max,
    };
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
        info!(
            "open file limit raised from {} to {}",
            limit.rlim_cur, raised.rlim_cur
        );
    } else {
        warn!(
            "cannot raise open file limit from {}: {}",
            limit.rlim_cur,
            std::io::Error::last_os_error()
        );
    }
}

#[cfg(not(unix))]
fn raise_nofile_limit() {}

async fn run(args: Args) -> Result<(), String> {
    raise_nofile_limit();
    tokio::spawn(quota::clock::run());
    let raw = std::fs::read_to_string(&args.config)
        .map_err(|e| format!("cannot read config {}: {e}", args.config.display()))?;
    let config = config::parse(&raw, &args.config)?;

    let db = match &config.state_file {
        Some(state) if state.enabled => Some((
            Arc::new(StateDb::open(&state.path)?),
            Duration::from_secs(state.flush_secs),
        )),
        _ => None,
    };
    if db.is_none() {
        info!("state persistence disabled; usage resets on restart");
    }

    // Bind everything up front so a bad config fails fast, before any
    // forwarding starts.
    let store_path = config.panel().map(|panel| panel.path.clone());
    let stored = store_path
        .as_deref()
        .and_then(|path| restore(&config, &raw, path));
    let from_panel = stored.is_some();
    let effective = stored.unwrap_or_else(|| config.clone());
    let (book, entries) = match &db {
        Some((db, _)) => (
            db.load_book()?.unwrap_or_default(),
            db.recent_entries(accounting::RECENT_ENTRIES)?,
        ),
        None => (Book::default(), Vec::new()),
    };
    if db.is_none() && effective.accounting.active_remote().is_some() {
        warn!("remote accounting without state_file keeps balances in memory only");
    }
    let limits = RemoteLimits::new(&book);
    let mut runtime = Runtime::new(db.as_ref().map(|(db, _)| db.clone()), limits.clone());
    runtime.apply(&effective).await?;
    if effective.users.is_empty() {
        info!("no users configured yet; add them from the panel");
    }

    if let Some(api) = &config.api {
        let listener = TcpListener::bind(api.listen)
            .await
            .map_err(|e| format!("cannot bind api {}: {e}", api.listen))?;
        info!("api listening on http://{}", api.listen);
        if api.token.is_none() && !api.listen.ip().is_loopback() {
            warn!(
                "api on {} has no token: anyone who can reach it can read usage",
                api.listen
            );
        }
        let router = api::router(runtime.users(), api.token.clone());
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                error!("api server failed: {e}");
            }
        });
    }

    let live = watch::Sender::new(Arc::new(Live {
        config: effective,
        revision: 0,
        from_panel,
    }));
    let engine = Engine::new(
        db.as_ref().map(|(db, _)| db.clone()),
        live.subscribe(),
        runtime.users(),
        limits.clone(),
        book,
        entries,
    );
    let accounting_status = engine.status();
    let (command_tx, command_rx) = mpsc::channel(8);
    tokio::spawn(engine.run(command_rx));
    let (save_tx, mut save_rx) = mpsc::channel(1);
    if let Some(panel) = config.panel() {
        let listener = TcpListener::bind(panel.listen)
            .await
            .map_err(|e| format!("cannot bind panel {}: {e}", panel.listen))?;
        info!("panel listening on http://{}", panel.listen);
        if !panel.listen.ip().is_loopback() {
            warn!(
                "panel on {} is served over plain http: put it behind an https reverse proxy",
                panel.listen
            );
        }
        if !panel.has_token() && !panel.has_login() {
            warn!(
                "panel on {} has no token or login: anyone who can reach it can change users and rules, so keep it behind an authenticating proxy such as Cloudflare Access",
                panel.listen
            );
        }
        let router = panel::router(
            panel,
            Channels {
                live: live.subscribe(),
                users: runtime.users(),
                pools: runtime.pools(),
                saves: save_tx,
                accounting: accounting_status,
                commands: command_tx,
            },
        );
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                error!("panel server failed: {e}");
            }
        });
    }

    let flusher = db.map(|(db, flush_interval)| {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(state::run_flush_task(
            db,
            runtime.users(),
            flush_interval,
            shutdown_rx,
        ));
        (shutdown_tx, task)
    });

    let mut file_raw = raw.clone();
    let (reload_tx, mut reload_rx) = mpsc::channel(1);
    if args.no_reload {
        info!("config auto-reload disabled");
    } else {
        tokio::spawn(runtime::watch_config(
            args.config.clone(),
            raw,
            runtime::RELOAD_POLL,
            reload_tx,
        ));
    }

    let shutdown = wait_for_shutdown();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            Some(raw) = reload_rx.recv() => {
                let _update = limits.update.lock().await;
                file_raw = raw;
                if let Some(next) = reload(&mut runtime, &config, &args.config, &file_raw).await {
                    if let Some(path) = &store_path
                        && live.borrow().from_panel
                    {
                        info!("config file changed, dropping changes saved from the panel");
                        panel::remove_store(path);
                    }
                    publish(&live, next, false);
                }
            }
            Some(request) = save_rx.recv() => {
                let _update = limits.update.lock().await;
                let result = match &store_path {
                    Some(path) => save(&mut runtime, &live, path, &file_raw, request.edit).await,
                    None => Err(SaveError::Failed("the panel is disabled".into())),
                };
                let _ = request.reply.send(result);
            }
        }
    }

    let Some((shutdown_tx, flusher)) = flusher else {
        info!("shutting down");
        return Ok(());
    };
    info!("shutting down, flushing state");
    let _ = shutdown_tx.send(true);
    if let Err(e) = flusher.await {
        error!("flush task failed on shutdown: {e}");
    }
    Ok(())
}

fn restore(file: &Config, raw: &str, path: &Path) -> Option<Config> {
    let store = panel::load_store(path)?;
    if store.base != raw {
        info!("config file changed since the panel last saved, dropping the panel's changes");
        panel::remove_store(path);
        return None;
    }
    let edited = Config {
        total_quota: store.total_quota,
        accounting: store.accounting.unwrap_or_else(|| file.accounting.clone()),
        single_user: store.single_user.unwrap_or(file.single_user),
        users: store.users,
        ..file.clone()
    };
    match config::check(edited) {
        Ok(config) => {
            info!(
                "using users and rules saved from the panel in {}",
                path.display()
            );
            Some(config)
        }
        Err(e) => {
            warn!("ignoring panel store {}: {e}", path.display());
            panel::remove_store(path);
            None
        }
    }
}

fn publish(live: &watch::Sender<Arc<Live>>, config: Config, from_panel: bool) -> u64 {
    let revision = live.borrow().revision + 1;
    live.send_replace(Arc::new(Live {
        config,
        revision,
        from_panel,
    }));
    revision
}

async fn reload(runtime: &mut Runtime, initial: &Config, path: &Path, raw: &str) -> Option<Config> {
    info!("config file changed, reloading");
    let next = match config::parse(raw, path) {
        Ok(next) => next,
        Err(e) => {
            error!("config reload rejected, keeping current config: {e}");
            return None;
        }
    };
    if let Err(e) = runtime.apply(&next).await {
        error!("config reload rejected, keeping current config: {e}");
        return None;
    }
    if next.api != initial.api {
        warn!("api settings changed; restart to apply them");
    }
    if next.panel != initial.panel {
        warn!("panel settings changed; restart to apply them");
    }
    if next.state_file != initial.state_file {
        warn!("state_file settings changed; restart to apply them");
    }
    Some(next)
}

async fn save(
    runtime: &mut Runtime,
    live: &watch::Sender<Arc<Live>>,
    path: &Path,
    file_raw: &str,
    edit: ConfigEdit,
) -> Result<u64, SaveError> {
    let current = live.borrow().clone();
    if edit.revision != current.revision {
        return Err(SaveError::Conflict(
            "the config changed after this page loaded it".into(),
        ));
    }
    let mut accounting = edit
        .accounting
        .unwrap_or_else(|| current.config.accounting.clone());
    panel::keep_secret(&mut accounting, &current.config.accounting);
    let store = Store {
        base: file_raw.to_owned(),
        total_quota: edit.total_quota,
        accounting: Some(accounting),
        single_user: Some(edit.single_user),
        users: edit.users,
    };
    let next = config::check(Config {
        total_quota: store.total_quota,
        accounting: store.accounting.clone().unwrap_or_default(),
        single_user: edit.single_user,
        users: store.users.clone(),
        ..current.config.clone()
    })
    .map_err(SaveError::Invalid)?;
    let previous = tokio::fs::read(path).await.ok();
    panel::write_store(path, &store)
        .await
        .map_err(SaveError::Failed)?;
    if let Err(e) = runtime.apply(&next).await {
        match previous {
            Some(bytes) => {
                if let Err(e) = tokio::fs::write(path, bytes).await {
                    error!("cannot restore panel store {}: {e}", path.display());
                }
            }
            None => panel::remove_store(path),
        }
        return Err(SaveError::Invalid(e));
    }
    info!("panel changes saved to {}", path.display());
    Ok(publish(live, next, true))
}

#[cfg(unix)]
async fn wait_for_shutdown() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sigterm = signal(SignalKind::terminate()).expect("cannot install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}
