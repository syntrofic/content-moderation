use crate::store::{InputKind, JobStatus, Store};
use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use image::{
    ImageDecoder, ImageFormat,
    codecs::{jpeg::JpegDecoder, png::PngDecoder, webp::WebPDecoder},
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{error::Error, io::Cursor, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

const TEXT_LIMIT: usize = 16_000;
const JSON_LIMIT: usize = 100_000;
const IMAGE_LIMIT: usize = 3_250_000;
const MAX_IMAGE_PATCHES: u64 = 10_000;
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub struct App {
    store: Store,
    wake: Arc<Notify>,
    capacity: u32,
    policy: Arc<str>,
    token_hash: [u8; 32],
    uploads: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
}

impl App {
    pub fn new(
        store: Store,
        wake: Arc<Notify>,
        capacity: u32,
        policy: String,
        token: &str,
    ) -> Self {
        Self {
            store,
            wake,
            capacity,
            policy: policy.into(),
            token_hash: Sha256::digest(token.as_bytes()).into(),
            uploads: Arc::new(Semaphore::new(capacity.min(48) as usize)),
            waiting: Arc::new(Semaphore::new(capacity.min(192) as usize)),
        }
    }
}

pub fn router(app: App) -> Router {
    Router::new()
        .route("/v1/jobs", post(submit))
        .route("/v1/jobs/{id}", get(status))
        .route_layer(middleware::from_fn_with_state(app.clone(), authorize))
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .layer(middleware::map_response(
            |mut response: Response| async move {
                response
                    .headers_mut()
                    .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                response
            },
        ))
        .with_state(app)
}

async fn authorize(State(app): State<App>, request: Request, next: Next) -> Response {
    let valid = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .is_some_and(|(scheme, token)| {
            scheme.eq_ignore_ascii_case("Bearer")
                && bool::from(app.token_hash.ct_eq(&Sha256::digest(token.as_bytes())))
        });
    if valid {
        next.run(request).await
    } else {
        (
            [(header::WWW_AUTHENTICATE, "Bearer")],
            error(StatusCode::UNAUTHORIZED, "unauthorized"),
        )
            .into_response()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TextInput {
    text: String,
}

async fn submit(State(app): State<App>, request: Request) -> Response {
    let immediate_status = request
        .headers()
        .get("prefer")
        .is_some_and(|v| v == "wait=2");
    let Some(kind) = input_kind(request.headers()) else {
        return error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_content_type",
        );
    };
    let Ok(_upload) = app.uploads.try_acquire() else {
        return busy("uploads_busy");
    };
    let limit = if kind == InputKind::Text {
        JSON_LIMIT
    } else {
        IMAGE_LIMIT
    };
    let body =
        match tokio::time::timeout(UPLOAD_TIMEOUT, to_bytes(request.into_body(), limit)).await {
            Err(_) => return error(StatusCode::REQUEST_TIMEOUT, "upload_timeout"),
            Ok(Err(problem)) => {
                if problem
                    .source()
                    .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>())
                {
                    return error(StatusCode::PAYLOAD_TOO_LARGE, "input_too_large");
                }
                return error(StatusCode::BAD_REQUEST, "invalid_body");
            }
            Ok(Ok(body)) => body,
        };
    let payload = if kind == InputKind::Text {
        let Ok(input) = serde_json::from_slice::<TextInput>(&body) else {
            return error(StatusCode::BAD_REQUEST, "invalid_text_request");
        };
        if input.text.len() > TEXT_LIMIT {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "text_too_large");
        }
        if input.text.trim().is_empty() {
            return error(StatusCode::BAD_REQUEST, "empty_text");
        }
        input.text.into_bytes()
    } else {
        let Some((width, height)) = image_dimensions(&body, kind) else {
            return error(StatusCode::BAD_REQUEST, "invalid_image");
        };
        let patches = u64::from(width.div_ceil(32)) * u64::from(height.div_ceil(32));
        if patches > MAX_IMAGE_PATCHES {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "image_dimensions_too_large");
        }
        body.into()
    };

    match app
        .store
        .submit(kind, payload, app.policy, app.capacity)
        .await
    {
        Ok(Some(id)) => {
            app.wake.notify_one();
            let url = format!("/v1/jobs/{id}");
            (
                StatusCode::ACCEPTED,
                [
                    (header::LOCATION, url.as_str()),
                    (
                        header::RETRY_AFTER,
                        if immediate_status { "0" } else { "1" },
                    ),
                ],
                Json(json!({"id": id, "status_url": url})),
            )
                .into_response()
        }
        Ok(None) => busy("queue_full"),
        Err(problem) => db_error(problem),
    }
}

async fn status(State(app): State<App>, Path(id): Path<String>, headers: HeaderMap) -> Response {
    let Ok(id) = Uuid::parse_str(&id) else {
        return error(StatusCode::NOT_FOUND, "job_not_found");
    };
    let id = id.to_string();
    let mut events = app.store.completed.subscribe();
    let mut result = app.store.status(id.clone()).await;
    let mut waited = false;
    if matches!(result, Ok(Some(JobStatus::Queued | JobStatus::Running)))
        && headers.get("prefer").is_some_and(|v| v == "wait=2")
        && let Ok(_permit) = app.waiting.try_acquire()
    {
        let signal = async {
            while let Ok(completed) = events.recv().await {
                if completed == id {
                    break;
                }
            }
        };
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), signal).await;
        waited = true;
        result = app.store.status(id).await;
    }
    match result {
        Ok(Some(JobStatus::Completed(verdict))) => verdict.label().into_response(),
        Ok(Some(JobStatus::Failed(code))) => error(StatusCode::BAD_GATEWAY, &code),
        Ok(Some(JobStatus::Queued)) => pending("queued", waited),
        Ok(Some(JobStatus::Running)) => pending("running", waited),
        Ok(None) => error(StatusCode::NOT_FOUND, "job_not_found"),
        Err(problem) => db_error(problem),
    }
}

fn input_kind(headers: &HeaderMap) -> Option<InputKind> {
    let content_type = headers.get(header::CONTENT_TYPE)?.to_str().ok()?;
    let mime = content_type.split(';').next()?.trim().to_ascii_lowercase();
    InputKind::from_mime(&mime)
}

fn image_dimensions(body: &[u8], kind: InputKind) -> Option<(u32, u32)> {
    let bytes = Cursor::new(body);
    match (kind, image::guess_format(body).ok()?) {
        (InputKind::Jpeg, ImageFormat::Jpeg) => Some(JpegDecoder::new(bytes).ok()?.dimensions()),
        (InputKind::Png, ImageFormat::Png) => {
            let decoder = PngDecoder::new(bytes).ok()?;
            (!decoder.is_apng().ok()?).then(|| decoder.dimensions())
        }
        (InputKind::WebP, ImageFormat::WebP) => {
            let decoder = WebPDecoder::new(bytes).ok()?;
            (!decoder.has_animation()).then(|| decoder.dimensions())
        }
        _ => None,
    }
    .filter(|&(width, height)| width > 0 && height > 0)
}

fn pending(status: &str, waited: bool) -> Response {
    (
        StatusCode::ACCEPTED,
        [(header::RETRY_AFTER, if waited { "0" } else { "1" })],
        Json(json!({"status": status})),
    )
        .into_response()
}

fn busy(code: &str) -> Response {
    (
        [(header::RETRY_AFTER, "1")],
        error(StatusCode::SERVICE_UNAVAILABLE, code),
    )
        .into_response()
}

fn db_error(problem: anyhow::Error) -> Response {
    tracing::error!(error = %problem, "Moderation database operation failed");
    error(StatusCode::INTERNAL_SERVER_ERROR, "database_error")
}

fn error(status: StatusCode, code: &str) -> Response {
    (status, Json(json!({ "error": code }))).into_response()
}
