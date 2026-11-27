mod api;
mod decisions;
mod store;
mod worker;

#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use std::{env, fs::File, io::Read, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Notify};
use tokio_util::sync::CancellationToken;

const MAX_POLICY_BYTES: usize = 8192;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_target(false).init();

    let listen = setting("MODERATION_LISTEN", "127.0.0.1:18181")?.parse::<SocketAddr>()?;
    let workers = bounded("MODERATION_WORKERS", 4, 64)? as usize;
    let capacity = bounded("MODERATION_CAPACITY", 32, 1024)?;
    ensure!(
        capacity as usize >= workers,
        "capacity must be at least workers"
    );
    let retention = bounded("MODERATION_RESULT_TTL_SECS", 1800, 86400)?;
    let timeout = bounded("MODERATION_UPSTREAM_TIMEOUT_SECS", 20, 120)?;
    let data = PathBuf::from(setting("MODERATION_DATA", "data")?);
    let policy = load_policy()?;
    let token = required_token("MODERATION_API_TOKEN")?;
    let reject_threshold: f64 = setting(
        "MODERATION_REJECT_THRESHOLD",
        &decisions::DEFAULT_REJECT_THRESHOLD.to_string(),
    )?
    .parse()
    .context("MODERATION_REJECT_THRESHOLD must be a decimal probability")?;
    ensure!(
        reject_threshold > 0.0 && reject_threshold < 1.0,
        "MODERATION_REJECT_THRESHOLD must be between 0 and 1 (exclusive)"
    );
    let model = decisions::Client::new(
        &required_token("OPENROUTER_API_KEY")?,
        Duration::from_secs(u64::from(timeout)),
        reject_threshold,
    )?;

    let listener = TcpListener::bind(listen)
        .await
        .context("bind HTTP listener")?;
    let (store, _data_lock) = store::Store::open(&data, retention).await?;
    let wake = Arc::new(Notify::new());
    let shutdown = CancellationToken::new();
    let app = api::router(api::App::new(
        store.clone(),
        Arc::clone(&wake),
        capacity,
        policy,
        &token,
    ));

    tracing::info!(address = %listener.local_addr()?, workers, capacity, reject_threshold, "Moderation service listening");
    let server_shutdown = shutdown.clone();
    let server = async {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown_signal().await;
                server_shutdown.cancel();
            })
            .await
            .context("serve HTTP")
    };
    tokio::try_join!(server, worker::run(store, model, wake, workers, &shutdown))?;
    Ok(())
}

fn setting(name: &str, default: &str) -> Result<String> {
    match env::var(name) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Ok(default.into()),
        Err(error) => Err(error).with_context(|| format!("read {name}")),
    }
}

fn bounded(name: &str, default: u32, max: u32) -> Result<u32> {
    let value = setting(name, &default.to_string())?
        .parse()
        .with_context(|| format!("{name} must be a positive integer"))?;
    ensure!((1..=max).contains(&value), "{name} must be in 1..={max}");
    Ok(value)
}

fn required_token(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("set {name}"))?;
    ensure!(
        !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_graphic()),
        "{name} must be a non-empty ASCII token without spaces"
    );
    Ok(value)
}

fn load_policy() -> Result<String> {
    let Some(path) = env::var_os("MODERATION_POLICY_FILE") else {
        return Ok(include_str!("../policy.txt").trim().into());
    };
    let mut policy = String::new();
    File::open(&path)
        .context("open MODERATION_POLICY_FILE")?
        .take((MAX_POLICY_BYTES + 1) as u64)
        .read_to_string(&mut policy)
        .context("read MODERATION_POLICY_FILE as UTF-8")?;
    ensure!(
        policy.len() <= MAX_POLICY_BYTES,
        "policy exceeds {MAX_POLICY_BYTES} bytes"
    );
    ensure!(!policy.trim().is_empty(), "policy is empty");
    Ok(policy.trim().into())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = tokio::signal::ctrl_c() => {},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
