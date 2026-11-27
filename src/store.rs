use crate::decisions::Verdict;
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    fs::{self, File},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InputKind {
    Text,
    Jpeg,
    Png,
    WebP,
}

impl InputKind {
    pub fn mime(self) -> &'static str {
        match self {
            Self::Text => "application/json",
            Self::Jpeg => "image/jpeg",
            Self::Png => "image/png",
            Self::WebP => "image/webp",
        }
    }

    pub fn from_mime(mime: &str) -> Option<Self> {
        match mime {
            "application/json" => Some(Self::Text),
            "image/jpeg" => Some(Self::Jpeg),
            "image/png" => Some(Self::Png),
            "image/webp" => Some(Self::WebP),
            _ => None,
        }
    }
}

pub struct Job {
    pub id: String,
    pub kind: InputKind,
    pub payload: Vec<u8>,
    pub policy: String,
    pub attempt: u32,
}

pub enum JobStatus {
    Queued,
    Running,
    Completed(Verdict),
    Failed(String),
}

pub enum Completion {
    Verdict(Verdict),
    Failed(&'static str),
    Retry(i64),
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    retention: u32,
    pub completed: tokio::sync::broadcast::Sender<String>,
}

impl Store {
    pub async fn open(data: &Path, retention: u32) -> Result<(Self, File)> {
        let data = data.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut dir = fs::DirBuilder::new();
            dir.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                dir.mode(0o700);
            }
            dir.create(&data).context("create moderation data directory")?;
            let lock = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(data.join("service.lock"))?;
            lock.try_lock().context("lock moderation data directory")?;

            let conn = Connection::open(data.join("moderation.sqlite3"))?;
            conn.busy_timeout(Duration::from_secs(5))?;
            conn.execute_batch(
                "PRAGMA secure_delete = ON;
                 CREATE TABLE IF NOT EXISTS jobs (
                    seq INTEGER PRIMARY KEY,
                    id TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL DEFAULT 'queued',
                    kind TEXT NOT NULL,
                    payload BLOB,
                    policy TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    ready_at INTEGER NOT NULL DEFAULT (unixepoch()),
                    finished_at INTEGER,
                    error TEXT
                 );
                 CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (ready_at, seq) WHERE status = 'queued';
                 CREATE INDEX IF NOT EXISTS jobs_running ON jobs (seq) WHERE status = 'running';
                 CREATE INDEX IF NOT EXISTS jobs_finished ON jobs (finished_at) WHERE finished_at IS NOT NULL;
                 UPDATE jobs SET status = 'queued', attempts = attempts - 1, ready_at = unixepoch()
                 WHERE status = 'running';",
            )?;
            Ok((Self { connection: Arc::new(Mutex::new(conn)), retention, completed: tokio::sync::broadcast::channel(256).0 }, lock))
        })
        .await
        .context("open SQLite task failed")?
    }

    async fn query<T: Send + 'static>(
        &self,
        run: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|_| anyhow::anyhow!("SQLite lock poisoned"))?;
            run(&conn)
        })
        .await
        .context("SQLite task failed")?
    }

    pub async fn submit(
        &self,
        kind: InputKind,
        payload: Vec<u8>,
        policy: Arc<str>,
        capacity: u32,
    ) -> Result<Option<String>> {
        self.query(move |conn| {
            let id = Uuid::new_v4().to_string();
            let added = conn.execute(
                "INSERT INTO jobs (id, kind, payload, policy)
                 SELECT ?1, ?2, ?3, ?4
                 WHERE (SELECT count(*) FROM jobs WHERE status = 'queued')
                     + (SELECT count(*) FROM jobs WHERE status = 'running') < ?5",
                params![id, kind.mime(), payload, &*policy, capacity],
            )?;
            Ok((added == 1).then_some(id))
        })
        .await
    }

    pub async fn claim(&self) -> Result<Option<Job>> {
        self.query(|conn| {
            let tx = conn.unchecked_transaction()?;
            let row = tx.query_row(
                "UPDATE jobs SET status = 'running', attempts = attempts + 1
                 WHERE seq = (SELECT seq FROM jobs WHERE status = 'queued' AND ready_at <= unixepoch()
                              ORDER BY ready_at, seq LIMIT 1)
                 RETURNING id, kind, payload, policy, attempts",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            ).optional()?;
            tx.commit()?;
            row.map(|(id, kind, payload, policy, attempt)| {
                Ok(Job { id, kind: InputKind::from_mime(&kind).context("invalid job kind")?, payload, policy, attempt })
            }).transpose()
        }).await
    }

    pub async fn status(&self, id: String) -> Result<Option<JobStatus>> {
        let retention = self.retention;
        self.query(move |conn| {
            let row = conn
                .query_row(
                    "SELECT status, error FROM jobs
                 WHERE id = ?1 AND (finished_at IS NULL OR finished_at > unixepoch() - ?2)",
                    params![id, retention],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                )
                .optional()?;
            row.map(|(status, error)| {
                Ok(match status.as_str() {
                    "queued" => JobStatus::Queued,
                    "running" => JobStatus::Running,
                    "approved" => JobStatus::Completed(Verdict::Approved),
                    "rejected" => JobStatus::Completed(Verdict::Rejected),
                    "failed" => JobStatus::Failed(error.context("missing job error")?),
                    _ => bail!("invalid job state"),
                })
            })
            .transpose()
        })
        .await
    }

    pub async fn complete(&self, id: String, outcome: Completion) -> Result<()> {
        let terminal = !matches!(outcome, Completion::Retry(_));
        let finished_id = id.clone();
        self.query(move |conn| {
            let changed = if let Completion::Retry(delay) = outcome {
                conn.execute(
                    "UPDATE jobs SET status = 'queued', ready_at = unixepoch() + ?2 WHERE id = ?1 AND status = 'running'",
                    params![id, delay],
                )?
            } else {
                let (status, error) = match outcome {
                    Completion::Verdict(Verdict::Approved) => ("approved", None),
                    Completion::Verdict(Verdict::Rejected) => ("rejected", None),
                    Completion::Failed(code) => ("failed", Some(code)),
                    Completion::Retry(_) => unreachable!(),
                };
                conn.execute(
                    "UPDATE jobs SET status = ?2, error = ?3, payload = NULL, policy = NULL,
                         finished_at = unixepoch() WHERE id = ?1 AND status = 'running'",
                    params![id, status, error],
                )?
            };
            ensure!(changed == 1, "job was not running when completed");
            Ok(())
        }).await?;
        if terminal {
            let _ = self.completed.send(finished_id);
        }
        Ok(())
    }

    pub async fn cleanup(&self) -> Result<()> {
        let retention = self.retention;
        self.query(move |conn| {
            conn.execute(
                "DELETE FROM jobs WHERE finished_at <= unixepoch() - ?1",
                [retention],
            )?;
            Ok(())
        })
        .await
    }
}
