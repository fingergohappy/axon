use std::{path::PathBuf, sync::Mutex};

use anyhow::{Context, Result, anyhow, ensure};
use axon_proto::config::NodeConfig;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use p256::{
    ecdsa::{Signature, SigningKey, signature::Signer},
    pkcs8::DecodePrivateKey,
};
use reqwest::{Client, Url};
use serde_json::{Value, json};
use tokio_rustls::rustls::pki_types::{PrivatePkcs8KeyDer, pem::PemObject};

use super::{Message, Outcome, builder, endpoint, post};

pub(super) struct Apns {
    http: Client,
    prod: Url,
    sandbox: Url,
    bundle: String,
    key: SigningKey,
    key_id: String,
    team_id: String,
    jwt: Mutex<Option<(i64, String)>>,
}

/// Where the key is read from, if there is one.
pub(crate) fn key_path(config: &NodeConfig) -> Result<Option<PathBuf>> {
    let path = config.apns_key_path.trim();
    (!path.is_empty())
        .then(|| crate::expand(path).map(PathBuf::from))
        .transpose()
}

impl Apns {
    pub(super) fn load(cfg: &NodeConfig) -> Result<Option<Self>> {
        let credentials = [
            &cfg.apns_key_path,
            &cfg.apns_key_id,
            &cfg.apns_team_id,
            &cfg.apns_bundle_id,
        ];
        if credentials.iter().all(|s| s.trim().is_empty()) {
            return Ok(None);
        }
        ensure!(
            credentials.iter().all(|s| !s.trim().is_empty()),
            "incomplete APNs credentials"
        );
        let der = PrivatePkcs8KeyDer::from_pem_file(key_path(cfg)?.context("missing APNs key")?)
            .map_err(|_| anyhow!("cannot read APNs PKCS#8 PEM"))?;
        // Apple .p8 files can omit the optional ECPrivateKey publicKey.
        let key = SigningKey::from_pkcs8_der(der.secret_pkcs8_der())
            .map_err(|_| anyhow!("invalid APNs P-256 key"))?;
        let (prod, sandbox) = if cfg.apns_endpoint.trim().is_empty() {
            (
                endpoint("https://api.push.apple.com")?,
                endpoint("https://api.sandbox.push.apple.com")?,
            )
        } else {
            let url = endpoint(&cfg.apns_endpoint)?;
            ensure!(url.query().is_none(), "unexpected APNs endpoint query");
            (url.clone(), url)
        };
        Ok(Some(Self {
            http: builder()?.http2_prior_knowledge().build()?,
            prod,
            sandbox,
            bundle: cfg.apns_bundle_id.trim().to_owned(),
            key,
            key_id: cfg.apns_key_id.trim().to_owned(),
            team_id: cfg.apns_team_id.trim().to_owned(),
            jwt: Mutex::new(None),
        }))
    }

    pub(super) fn jwt(&self, now: i64) -> Result<String> {
        let mut cache = self
            .jwt
            .lock()
            .map_err(|_| anyhow!("APNs JWT cache unavailable"))?;
        if let Some((iat, token)) = &*cache
            && (0..45 * 60).contains(&(now - iat))
        {
            return Ok(token.clone());
        }
        let encode = |value: Value| URL_SAFE_NO_PAD.encode(value.to_string());
        let header = encode(json!({"alg":"ES256","kid":self.key_id}));
        let claims = encode(json!({"iss":self.team_id,"iat":now}));
        let input = format!("{header}.{claims}");
        // JWS uses the fixed-size 64-byte r || s representation.
        let sig: Signature = self
            .key
            .try_sign(input.as_bytes())
            .map_err(|_| anyhow!("APNs signing failed"))?;
        let token = format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()));
        *cache = Some((now, token.clone()));
        Ok(token)
    }

    pub(super) async fn send(&self, token: &str, env: &str, message: Message<'_>) -> Outcome {
        let mut url = if env == "sandbox" {
            self.sandbox.clone()
        } else {
            self.prod.clone()
        };
        url.path_segments_mut()
            .unwrap()
            .pop_if_empty()
            .extend(["3", "device", token]);
        let now = Utc::now().timestamp();
        let Ok(jwt) = self.jwt(now) else {
            tracing::warn!("APNs signing failed");
            return Outcome::Failed;
        };
        let (kind, topic, body) = match message {
            Message::Alert(n) => {
                let mut meta = json!({
                    "event":n.event, "sessionId":n.session_id, "machineId":n.machine_id,
                    "provider":n.provider, "seq":n.seq
                });
                if !n.perm_id.is_empty() {
                    meta["permId"] = json!(n.perm_id);
                }
                if !n.ask_id.is_empty() {
                    meta["askId"] = json!(n.ask_id);
                }
                (
                    "alert",
                    self.bundle.clone(),
                    json!({
                        "aps":{
                            "alert":{"title":n.title,"body":n.body},
                            "category":n.category, "sound":"default", "interruption-level":"time-sensitive",
                        },
                        "siligo":meta
                    }),
                )
            }
            Message::Live(u) => {
                let event = match u.event.trim() {
                    "" => "update",
                    event => event,
                };
                (
                    "liveactivity",
                    format!("{}.push-type.liveactivity", self.bundle),
                    json!({
                        "aps":{
                            "timestamp":now, "event":event,
                            "content-state":{
                                "status":u.status, "stepText":u.step_text, "ctxPct":u.ctx_pct,
                                "elapsedSec":u.elapsed_sec, "pendingAction":u.pending_action,
                            }
                        }
                    }),
                )
            }
        };
        let request = self
            .http
            .post(url)
            .bearer_auth(jwt)
            .header("apns-topic", topic)
            .header("apns-priority", "10")
            .header("apns-push-type", kind)
            .json(&body);
        post(request, false).await
    }
}
