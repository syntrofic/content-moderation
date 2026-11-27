use crate::{
    api,
    decisions::{Client, DEFAULT_REJECT_THRESHOLD, Verdict},
    store::{Completion, InputKind, JobStatus, Store},
    worker,
};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    io::Cursor,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, Semaphore, mpsc},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const TOKEN: &str = "test-token";
const POLICY: &str = "test policy";

#[tokio::test]
async fn forty_eight_reviews_run_together_and_status_wakes_on_completion() {
    let batch = Arc::new(tokio::sync::Barrier::new(49));
    let gate = batch.clone();
    let upstream = Router::new().route(
        "/api/alpha/decisions",
        post(move || {
            let gate = gate.clone();
            async move {
                gate.wait().await;
                answer("approved")
            }
        }),
    );
    let (base, _server) = serve(upstream).await;
    let service = TestService::start(&base, 48, 96).await;
    let mut paths = Vec::new();
    for _ in 0..48 {
        let response = service
            .post()
            .header("Prefer", "wait=2")
            .json(&json!({"text":"landscape"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.headers()[header::RETRY_AFTER], "0");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        paths.push(
            response.json::<Value>().await.unwrap()["status_url"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    let client = service.http.clone();
    let first = service.url(&paths[0]);
    let waiting = tokio::spawn(async move {
        client
            .get(first)
            .bearer_auth(TOKEN)
            .header("Prefer", "wait=2")
            .send()
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(8), batch.wait())
        .await
        .expect("48 concurrent model calls");
    assert_eq!(waiting.await.unwrap().text().await.unwrap(), "合格");
    for path in paths {
        assert_eq!(service.result(&path).await.text().await.unwrap(), "合格");
    }
    service.shutdown().await;
}

#[tokio::test]
async fn accepts_text_and_image_with_a_bounded_queue() {
    let (send, mut observed) = mpsc::channel(4);
    let gate = Arc::new(Semaphore::new(0));
    let upstream = Router::new().route(
        "/api/alpha/decisions",
        post({
            let gate = Arc::clone(&gate);
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer test-upstream");
                send.send(body.clone()).await.unwrap();
                gate.acquire().await.unwrap().forget();
                let mut response = answer("approved");
                if body["state"].is_array() {
                    response.0["answers"]["political"]["noul"] = json!(DEFAULT_REJECT_THRESHOLD);
                }
                response
            }
        }),
    );
    let (base, _upstream) = serve(upstream).await;
    let service = TestService::start(&base, 2, 3).await;

    let no_auth = service
        .http
        .post(service.url("/v1/jobs"))
        .send()
        .await
        .unwrap();
    assert_eq!(no_auth.status(), StatusCode::UNAUTHORIZED);
    let invalid_image = service
        .post()
        .header(header::CONTENT_TYPE, "image/png")
        .body("not PNG")
        .send()
        .await
        .unwrap();
    assert_eq!(invalid_image.status(), StatusCode::BAD_REQUEST);
    let oversized = service
        .post()
        .header(header::CONTENT_TYPE, "image/png")
        .body(vec![0; 3_250_001])
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let text = service.submit_text("例会改到周四").await;
    let mut png = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(32, 32)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let png = png.into_inner();
    let photo = submission(
        service
            .post()
            .header(header::CONTENT_TYPE, "image/png")
            .body(png.clone())
            .send()
            .await
            .unwrap(),
    )
    .await;

    let mut requests = [observe(&mut observed).await, observe(&mut observed).await];
    requests.sort_by_key(|body| body["state"].is_array());
    for body in &requests {
        assert_eq!(body["model"], "liquid/d1.2");
        let question = &body["questions"]["moderation"];
        assert_eq!(question["type"], "choice");
        assert_eq!(question["instructions"], POLICY);
        assert_eq!(question["criteria"].as_object().unwrap().len(), 2);
        for category in ["sexual", "political", "gore", "violence"] {
            assert_eq!(body["questions"][category]["type"], "noul");
            assert!(body["questions"][category]["instructions"].is_string());
        }
    }
    assert_eq!(requests[0]["state"], "例会改到周四");
    assert_eq!(
        requests[1]["state"][0],
        json!({
            "type": "image_url",
            "image_url": { "url": format!("data:image/png;base64,{}", STANDARD.encode(png)) }
        })
    );

    let queued = service.submit_text("第三个任务").await;
    let response = service.get(&queued).await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"status":"queued"})
    );
    assert!(observed.try_recv().is_err());
    let over_capacity = service
        .post()
        .json(&json!({"text":"第四个任务"}))
        .send()
        .await
        .unwrap();
    assert_eq!(over_capacity.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        over_capacity.json::<Value>().await.unwrap(),
        json!({"error":"queue_full"})
    );

    gate.add_permits(3);
    assert_eq!(service.result(&text).await.text().await.unwrap(), "合格");
    assert_eq!(service.result(&photo).await.text().await.unwrap(), "不合格");
    assert_eq!(service.result(&queued).await.text().await.unwrap(), "合格");
    service.shutdown().await;
}

#[tokio::test]
async fn retries_rate_limits_and_rejects_unknown_verdicts_as_errors() {
    let upstream = Router::new()
        .route("/api/alpha/decisions", post(mock_retry))
        .with_state(Arc::new(AtomicUsize::new(0)));
    let (base, _upstream) = serve(upstream).await;
    let service = TestService::start(&base, 1, 3).await;
    let retry = service.submit_text("retry").await;
    let invalid = service.submit_text("invalid").await;

    let response = service.result(&invalid).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error":"upstream_invalid_response"})
    );
    let response = service.result(&retry).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), "合格");
    service.shutdown().await;
}

#[tokio::test]
async fn recovers_interrupted_jobs_and_removes_terminal_payloads() {
    let data = TestDir::new();
    let (store, lock) = Store::open(&data.0, 1800).await.unwrap();
    assert!(Store::open(&data.0, 1800).await.is_err());
    let id = store
        .submit(InputKind::Text, b"private input".to_vec(), POLICY.into(), 1)
        .await
        .unwrap()
        .unwrap();
    let initial = store.claim().await.unwrap().unwrap();
    assert_eq!(initial.id, id);
    assert_eq!(initial.attempt, 1);
    drop(store);
    drop(lock);

    let (restarted, _lock) = Store::open(&data.0, 1800).await.unwrap();
    let recovered = restarted.claim().await.unwrap().unwrap();
    assert_eq!(recovered.id, id);
    assert_eq!(recovered.attempt, 1);
    assert_eq!(recovered.payload, b"private input");
    assert_eq!(recovered.policy, POLICY);
    restarted
        .complete(id.clone(), Completion::Verdict(Verdict::Approved))
        .await
        .unwrap();
    assert!(matches!(
        restarted.status(id.clone()).await.unwrap(),
        Some(JobStatus::Completed(Verdict::Approved))
    ));

    let db = rusqlite::Connection::open(data.0.join("moderation.sqlite3")).unwrap();
    let erased: bool = db
        .query_row(
            "SELECT payload IS NULL AND policy IS NULL FROM jobs WHERE id = ?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(erased);
    db.execute("UPDATE jobs SET finished_at = unixepoch() - 1801", [])
        .unwrap();
    assert!(restarted.status(id).await.unwrap().is_none());
    restarted.cleanup().await.unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, u32>(0))
            .unwrap(),
        0
    );
}

async fn mock_retry(
    State(calls): State<Arc<AtomicUsize>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if body["state"] == "invalid" {
        return answer("third-label").into_response();
    }
    if calls.fetch_add(1, Ordering::Relaxed) == 0 {
        return (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "2")]).into_response();
    }
    answer("approved").into_response()
}

fn answer(choice: &str) -> Json<Value> {
    Json(json!({ "answers": {
        "sexual": { "type": "noul", "noul": 0.01 },
        "political": { "type": "noul", "noul": 0.01 },
        "gore": { "type": "noul", "noul": 0.01 },
        "violence": { "type": "noul", "noul": 0.01 },
        "moderation": { "type": "choice", "choice": choice }
    } }))
}

async fn serve(app: Router) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, task)
}

async fn observe(rx: &mut mpsc::Receiver<Value>) -> Value {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn submission(response: reqwest::Response) -> String {
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let location = response.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        response.json::<Value>().await.unwrap()["status_url"],
        location
    );
    location
}

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("content-moderation-test-{}", Uuid::new_v4())))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct TestService {
    base: String,
    http: reqwest::Client,
    shutdown: CancellationToken,
    worker: JoinHandle<anyhow::Result<()>>,
    server: JoinHandle<()>,
    _lock: std::fs::File,
    _data: TestDir,
}

impl TestService {
    async fn start(upstream: &str, workers: usize, capacity: u32) -> Self {
        let data = TestDir::new();
        let (store, lock) = Store::open(&data.0, 1800).await.unwrap();
        let wake = Arc::new(Notify::new());
        let app = api::router(api::App::new(
            store.clone(),
            Arc::clone(&wake),
            capacity,
            POLICY.into(),
            TOKEN,
        ));
        let (base, server) = serve(app).await;
        let model = Client::new(
            "test-upstream",
            Duration::from_secs(10),
            DEFAULT_REJECT_THRESHOLD,
        )
        .unwrap()
        .with_endpoint(&format!("{upstream}/api/alpha/decisions"));
        let shutdown = CancellationToken::new();
        let cancel = shutdown.clone();
        let worker =
            tokio::spawn(async move { worker::run(store, model, wake, workers, &cancel).await });
        Self {
            base,
            http: reqwest::Client::new(),
            shutdown,
            worker,
            server,
            _lock: lock,
            _data: data,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn post(&self) -> reqwest::RequestBuilder {
        self.http.post(self.url("/v1/jobs")).bearer_auth(TOKEN)
    }

    async fn submit_text(&self, text: &str) -> String {
        submission(
            self.post()
                .json(&json!({"text":text}))
                .send()
                .await
                .unwrap(),
        )
        .await
    }

    async fn get(&self, path: &str) -> reqwest::Response {
        self.http
            .get(self.url(path))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap()
    }

    async fn result(&self, path: &str) -> reqwest::Response {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let response = self.get(path).await;
                if response.status() != StatusCode::ACCEPTED {
                    return response;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        self.worker.await.unwrap().unwrap();
        self.server.abort();
        let _ = self.server.await;
    }
}
