use crate::{
    decisions::{Client, Failure, Verdict},
    store::{Completion, Store},
};
use anyhow::{Context, Result};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::Notify,
    task::JoinSet,
    time::{MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;

const MAX_ATTEMPTS: u32 = 3;
type Finished = (String, u32, Result<Verdict, Failure>);

pub async fn run(
    store: Store,
    model: Client,
    wake: Arc<Notify>,
    workers: usize,
    shutdown: &CancellationToken,
) -> Result<()> {
    let mut tasks = JoinSet::<Finished>::new();
    let mut check_queue = interval(Duration::from_millis(500));
    check_queue.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cleanup = interval(Duration::from_secs(60));
    cleanup.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        while !shutdown.is_cancelled() && tasks.len() < workers {
            let Some(job) = store.claim().await.context("claim moderation job")? else {
                break;
            };
            let model = model.clone();
            tasks.spawn(async move {
                let started=std::time::Instant::now();
                let result = model.classify(&job).await;
                tracing::info!(job_id=%job.id, attempt=job.attempt, elapsed_ms=started.elapsed().as_millis(), "Moderation upstream completed");
                (job.id, job.attempt, result)
            });
        }

        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = wake.notified() => {},
            _ = check_queue.tick() => {},
            _ = cleanup.tick() => store.cleanup().await.context("clean moderation results")?,
            Some(joined) = tasks.join_next() => finish(&store, joined.context("moderation worker failed")?).await?,
        }
    }

    while let Some(joined) = tasks.join_next().await {
        finish(&store, joined.context("moderation worker failed")?).await?;
    }
    Ok(())
}

async fn finish(store: &Store, (id, attempt, result): Finished) -> Result<()> {
    let completion = match result {
        Ok(verdict) => Completion::Verdict(verdict),
        Err(failure) => {
            tracing::warn!(job_id = %id, attempt, error = failure.code, "Moderation attempt failed");
            match failure.retry_after {
                Some(delay) if attempt < MAX_ATTEMPTS => {
                    let seconds = delay.as_secs() as i64 + i64::from(delay.subsec_nanos() != 0);
                    // SQLite timestamps are whole seconds. Round the clock up to honor Retry-After.
                    Completion::Retry((1_i64 << attempt).max(seconds + 1))
                }
                _ => Completion::Failed(failure.code),
            }
        }
    };
    store
        .complete(id, completion)
        .await
        .context("record moderation result")
}
