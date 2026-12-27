//! Per-node push transports. Keep credentials, notification bodies and URLs
//! (including reqwest errors that can contain them) out of diagnostics.
use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Result, ensure};
use axon_proto::{config::NodeConfig, v1::DeviceRecord};
use http::StatusCode;
use reqwest::{Client, RequestBuilder, Url};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::time::Instant;

/// The longest pause that a relay can ask for. Its limits are for one day.
const MAX_PAUSE: Duration = Duration::from_secs(24 * 60 * 60);

mod apns;
#[cfg(test)]
mod tests;

#[derive(Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Notification {
    pub category: String,
    pub title: String,
    pub body: String,
    pub event: String,
    pub session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub perm_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ask_id: String,
    pub machine_id: String,
    pub provider: String,
    pub seq: i64,
}

#[derive(Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LiveActivityUpdate {
    pub session_id: String,
    pub status: String,
    pub step_text: String,
    pub ctx_pct: i64,
    pub elapsed_sec: i64,
    pub pending_action: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub event: String,
}

#[derive(Clone, Copy)]
enum Message<'a> {
    Alert(&'a Notification),
    Live(&'a LiveActivityUpdate),
}

#[derive(Default)]
pub(super) struct InvalidTokens {
    pub apns: bool,
    pub live: bool,
}

pub(super) struct PushClient {
    apns: Option<apns::Apns>,
    sandbox: bool,
    http: Client,
    relay: Option<Url>,
    relay_token: String,
    /// Device tokens that the relay takes nothing for until then.
    paused: Mutex<HashMap<String, Instant>>,
    bark: Option<Url>,
}

fn endpoint(raw: &str) -> Result<Url> {
    let url = Url::parse(raw.trim()).map_err(|_| anyhow::anyhow!("invalid push URL"))?;
    let local = match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    ensure!(
        (url.scheme() == "https" || (url.scheme() == "http" && local))
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "push URL requires HTTPS (or loopback HTTP) without userinfo or fragment"
    );
    Ok(url)
}

fn relay_endpoint(raw: &str) -> Result<Url> {
    let mut url = endpoint(raw)?;
    ensure!(url.query().is_none(), "unexpected relay URL query");
    url.path_segments_mut()
        .unwrap()
        .pop_if_empty()
        .extend(["v1", "notify"]);
    Ok(url)
}

fn builder() -> Result<reqwest::ClientBuilder> {
    Ok(crate::tls::http_client_builder()?
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(8)))
}

impl PushClient {
    pub(super) fn new(cfg: &NodeConfig) -> Result<Self> {
        let configured = cfg.push_relay();
        // No test may reach the relay that is in use.
        #[cfg(test)]
        let configured =
            configured.filter(|(url, _)| *url != axon_proto::config::DEFAULT_PUSH_RELAY_URL);
        let (relay, relay_token) = match configured {
            None => (None, String::new()),
            Some((url, token)) => (Some(relay_endpoint(url)?), token.to_owned()),
        };
        Ok(Self {
            apns: apns::Apns::load(cfg)?,
            sandbox: cfg.apns_sandbox,
            http: builder()?.build()?,
            relay,
            relay_token,
            paused: Mutex::default(),
            bark: (!cfg.bark_url.trim().is_empty())
                .then(|| endpoint(&cfg.bark_url))
                .transpose()?,
        })
    }

    pub(super) fn has_bark(&self) -> bool {
        self.bark.is_some()
    }

    /// Bark has one endpoint per node, without a device ID. It belongs to the
    /// devices that registered its URL. If none did, a muted device silences it
    /// unless another one that can be reached is not muted.
    pub(super) fn bark_muted(&self, devices: &[DeviceRecord]) -> bool {
        let Some(url) = &self.bark else { return false };
        let own = |d: &&DeviceRecord| {
            Url::parse(d.bark_url.trim()).is_ok_and(|u| {
                u.as_str().trim_end_matches('/') == url.as_str().trim_end_matches('/')
            })
        };
        let mut owners = devices.iter().filter(own).peekable();
        if owners.peek().is_some() {
            return owners.all(DeviceRecord::is_muted);
        }
        devices.iter().any(DeviceRecord::is_muted)
            && devices.iter().all(|d| {
                d.is_muted()
                    || (d.apns_token.is_empty()
                        && d.live_activity_token.is_empty()
                        && d.bark_url.is_empty())
            })
    }

    // Only the node operator can select an outbound Bark endpoint.
    pub(super) async fn bark(&self, n: &Notification) {
        let Some(url) = &self.bark else { return };
        let response = self
            .http
            .post(url.clone())
            .timeout(Duration::from_secs(6))
            .json(&json!({
                "title": n.title, "body": n.body, "group": "SiliGo",
                "url": format!("siligo://session/{}", n.session_id),
            }))
            .send()
            .await;
        if !response.is_ok_and(|r| r.status().is_success()) {
            tracing::warn!("Bark notification failed");
        }
    }

    fn environment(&self, device: &DeviceRecord) -> Option<&'static str> {
        let env = device.environment.trim();
        if env.eq_ignore_ascii_case("sandbox") || (env.is_empty() && self.sandbox) {
            Some("sandbox")
        } else if env.is_empty() || env.eq_ignore_ascii_case("production") {
            Some("production")
        } else {
            // Guessing the wrong environment can cause a false BadDeviceToken.
            None
        }
    }

    pub(super) fn has_device_backend(&self) -> bool {
        self.apns.is_some() || self.relay.is_some()
    }

    pub(super) fn can_send(&self, device: &DeviceRecord, session_id: &str) -> bool {
        self.has_device_backend()
            && !device.is_muted()
            && self.environment(device).is_some()
            && (!device.apns_token.is_empty() || has_activity(device, session_id))
    }

    pub(super) async fn send(
        &self,
        device: &DeviceRecord,
        n: &Notification,
        live: Option<&LiveActivityUpdate>,
    ) -> InvalidTokens {
        let Some(env) = self.environment(device) else {
            return InvalidTokens::default();
        };
        let (apns, live) = tokio::join!(
            self.deliver(&device.apns_token, env, Message::Alert(n)),
            async {
                match live {
                    Some(update) if has_activity(device, &update.session_id) => {
                        self.deliver(&device.live_activity_token, env, Message::Live(update))
                            .await
                    }
                    _ => false,
                }
            }
        );
        InvalidTokens { apns, live }
    }

    async fn deliver(&self, token: &str, env: &str, message: Message<'_>) -> bool {
        // Device registrations are external input. Never accept path syntax
        // for a token, whether we or the relay construct the APNs request.
        if token.is_empty()
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return false;
        }
        let (direct, relay) = tokio::join!(
            async {
                match &self.apns {
                    Some(apns) => apns.send(token, env, message).await,
                    None => Outcome::Skipped,
                }
            },
            self.relay(token, env, message)
        );
        // A success on either path contradicts a permanent rejection.
        !matches!(direct, Outcome::Accepted)
            && !matches!(relay, Outcome::Accepted)
            && (matches!(direct, Outcome::Invalid) || matches!(relay, Outcome::Invalid))
    }

    async fn relay(&self, token: &str, env: &str, message: Message<'_>) -> Outcome {
        let Some(url) = &self.relay else {
            return Outcome::Skipped;
        };
        if self.is_paused(token) {
            return Outcome::Skipped;
        }
        let body = match message {
            Message::Alert(n) => json!({
                "kind": "alert", "environment": env, "apnsToken": token, "notification": n,
            }),
            Message::Live(u) => json!({
                "kind": "liveactivity", "environment": env, "liveActivityToken": token, "update": u,
            }),
        };
        let mut request = self.http.post(url.clone()).json(&body);
        if !self.relay_token.is_empty() {
            request = request.bearer_auth(&self.relay_token);
        }
        let outcome = post(request, true).await;
        if let Outcome::Limited(Some(pause)) = outcome {
            self.pause(token, pause);
        }
        outcome
    }

    fn is_paused(&self, token: &str) -> bool {
        let paused = self.paused.lock().unwrap_or_else(PoisonError::into_inner);
        paused.get(token).is_some_and(|end| Instant::now() < *end)
    }

    fn pause(&self, token: &str, pause: Duration) {
        let now = Instant::now();
        let mut paused = self.paused.lock().unwrap_or_else(PoisonError::into_inner);
        paused.retain(|_, end| now < *end);
        paused.insert(token.to_owned(), now + pause.min(MAX_PAUSE));
    }
}

fn has_activity(device: &DeviceRecord, session_id: &str) -> bool {
    !device.live_activity_token.is_empty()
        && (device.session_id.is_empty() || device.session_id == session_id)
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Skipped,
    Accepted,
    Invalid,
    Failed,
    /// Too many requests, and how long to wait if the reply says so.
    Limited(Option<Duration>),
}

async fn post(request: RequestBuilder, relay: bool) -> Outcome {
    let Ok(mut response) = request.send().await else {
        tracing::warn!(relay, "push transport failed");
        return Outcome::Failed;
    };
    let status = response.status();
    if status.is_success() {
        return Outcome::Accepted;
    }
    // A redirect body is not a device rejection, even if it resembles one.
    if status.is_redirection() {
        tracing::warn!(relay, %status, "push redirect refused");
        return Outcome::Failed;
    }
    if status == StatusCode::GONE {
        return Outcome::Invalid;
    }
    // Says nothing about the device token, whatever is in the body.
    if status == StatusCode::TOO_MANY_REQUESTS {
        let pause = response
            .headers()
            .get(http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()?.trim().parse().ok())
            .map(Duration::from_secs);
        tracing::warn!(
            relay,
            seconds = pause.map(|p| p.as_secs()),
            "push limit reached"
        );
        return Outcome::Limited(pause);
    }
    // Bound untrusted rejection details, including chunked replies.
    let mut body = Vec::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(_) => return Outcome::Failed,
        };
        if body.len() + chunk.len() > 4096 {
            return Outcome::Failed;
        }
        body.extend_from_slice(&chunk);
    }
    if let Ok(error) = serde_json::from_slice::<Value>(&body) {
        let reason = error["reason"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| if relay { error["error"].as_str() } else { None });
        if (relay && (error["invalidToken"] == true || error["apnsStatus"] == 410))
            || ((status == StatusCode::BAD_REQUEST || relay)
                && matches!(
                    reason,
                    Some("Unregistered" | "BadDeviceToken" | "DeviceTokenNotForTopic")
                ))
        {
            return Outcome::Invalid;
        }
    }
    tracing::warn!(relay, %status, "push rejected");
    Outcome::Failed
}
