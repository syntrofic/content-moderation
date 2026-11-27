use crate::store::Job;
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{StatusCode, header::RETRY_AFTER};
use serde::Deserialize;
use serde_json::json;
use std::time::{Duration, SystemTime};

const ENDPOINT: &str = "https://openrouter.ai/api/alpha/decisions";
const MODEL: &str = "liquid/d1.2";
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_RETRY_WAIT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Approved,
    Rejected,
}

impl Verdict {
    pub fn label(self) -> &'static str {
        match self {
            Self::Approved => "合格",
            Self::Rejected => "不合格",
        }
    }
}

#[derive(Debug)]
pub struct Failure {
    pub code: &'static str,
    pub retry_after: Option<Duration>,
}

impl Failure {
    fn terminal(code: &'static str) -> Self {
        Self {
            code,
            retry_after: None,
        }
    }

    fn transient(code: &'static str, delay: Duration) -> Self {
        Self {
            code,
            retry_after: (delay <= MAX_RETRY_WAIT).then_some(delay),
        }
    }
}

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    endpoint: reqwest::Url,
}

impl Client {
    pub fn new(key: &str, timeout: Duration) -> anyhow::Result<Self> {
        let mut auth = reqwest::header::HeaderValue::from_str(&format!("Bearer {key}"))?;
        auth.set_sensitive(true);
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::AUTHORIZATION, auth);
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(5).min(timeout))
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self {
            http,
            endpoint: ENDPOINT.parse()?,
        })
    }

    #[cfg(test)]
    pub fn with_endpoint(mut self, endpoint: &str) -> Self {
        self.endpoint = endpoint.parse().unwrap();
        self
    }

    pub async fn classify(&self, job: &Job) -> Result<Verdict, Failure> {
        let state = if job.kind == crate::store::InputKind::Text {
            let text = std::str::from_utf8(&job.payload)
                .map_err(|_| Failure::terminal("stored_input_invalid"))?;
            json!(text)
        } else {
            let data = STANDARD.encode(&job.payload);
            json!([{ "type": "image_url", "image_url": {
                "url": format!("data:{};base64,{data}", job.kind.mime())
            } }])
        };
        let body = json!({
            "model": MODEL,
            "state": state,
            "questions": { "moderation": {
                "type": "choice",
                "instructions": job.policy,
                "criteria": {
                    "approved": "合格，内容符合审核规则",
                    "rejected": "不合格，内容违反审核规则"
                }
            } }
        });

        let mut response = self
            .http
            .post(self.endpoint.clone())
            .json(&body)
            .send()
            .await
            .map_err(transport_failure)?;
        let status = response.status();
        if !status.is_success() {
            tracing::warn!(job_id = %job.id, status = status.as_u16(), "OpenRouter rejected request");
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(parse_retry_after)
                .unwrap_or_default();
            return Err(match status {
                StatusCode::TOO_MANY_REQUESTS => {
                    Failure::transient("upstream_rate_limited", retry_after)
                }
                StatusCode::REQUEST_TIMEOUT => Failure::transient("upstream_timeout", retry_after),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    Failure::terminal("upstream_auth_failed")
                }
                StatusCode::PAYMENT_REQUIRED => Failure::terminal("upstream_payment_required"),
                status if status.is_server_error() => {
                    Failure::transient("upstream_unavailable", retry_after)
                }
                _ => Failure::terminal("upstream_request_rejected"),
            });
        }

        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(transport_failure)? {
            if chunk.len() > MAX_RESPONSE_BYTES - bytes.len() {
                return Err(Failure::terminal("upstream_invalid_response"));
            }
            bytes.extend_from_slice(&chunk);
        }
        let decision: Response = serde_json::from_slice(&bytes)
            .map_err(|_| Failure::terminal("upstream_invalid_response"))?;
        match decision.answers.moderation {
            Answer::Choice { choice } => Ok(choice),
            Answer::Refusal => Err(Failure::terminal("upstream_refused")),
            Answer::Other => Err(Failure::terminal("upstream_invalid_response")),
        }
    }
}

#[derive(Deserialize)]
struct Response {
    answers: Answers,
}

#[derive(Deserialize)]
struct Answers {
    moderation: Answer,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Answer {
    Choice {
        choice: Verdict,
    },
    Refusal,
    #[serde(other)]
    Other,
}

fn parse_retry_after(value: &str) -> Option<Duration> {
    value
        .parse::<u64>()
        .map(Duration::from_secs)
        .ok()
        .or_else(|| {
            let date = httpdate::parse_http_date(value).ok()?;
            Some(date.duration_since(SystemTime::now()).unwrap_or_default())
        })
}

fn transport_failure(error: reqwest::Error) -> Failure {
    let code = if error.is_timeout() {
        "upstream_timeout"
    } else {
        "upstream_unavailable"
    };
    Failure::transient(code, Duration::ZERO)
}
