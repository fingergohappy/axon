use super::*;
use axum::{Json, Router, body::Body, response::IntoResponse, routing::post};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::Utc;
use http::{HeaderMap, Uri, Version, header::AUTHORIZATION};
use ring::signature::{ECDSA_P256_SHA256_FIXED, UnparsedPublicKey};
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::mpsc};

struct Request {
    path: String,
    version: Version,
    headers: HeaderMap,
    body: Value,
}

async fn mock() -> (String, mpsc::UnboundedReceiver<Request>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let router = Router::new().fallback(post(
        move |uri: Uri, version: Version, headers: HeaderMap, Json(body): Json<Value>| async move {
            let path = uri.path().to_owned();
            let (status, rejection) = match path.as_str() {
                "/3/device/gone" => (410, json!({"reason":"Unregistered"})),
                "/3/device/wrong-topic" => (400, json!({"reason":"DeviceTokenNotForTopic"})),
                "/3/device/bad" => (400, json!({"reason":"BadDeviceToken"})),
                "/3/device/keep" => (400, json!({"reason":"BadTopic"})),
                "/bridge/v1/notify" if body["kind"] == "liveactivity" => {
                    (400, json!({"invalidToken":true}))
                }
                "/bridge/v1/notify" if body["apnsToken"] == "old" => (
                    400,
                    json!({"reason":"DeviceTokenNotForTopic","invalidToken":false}),
                ),
                "/bridge/v1/notify" if body["apnsToken"] == "retry" => {
                    (503, json!({"error":"Unavailable"}))
                }
                _ => (200, json!({})),
            };
            tx.send(Request {
                path,
                version,
                headers,
                body,
            })
            .unwrap();
            (StatusCode::from_u16(status).unwrap(), Json(rejection))
        },
    ));
    (serve(router).await, rx)
}

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

fn alert() -> Notification {
    Notification {
        category: "SILIGO_APPROVAL".into(),
        title: "Session".into(),
        body: "Allow build?".into(),
        session_id: "s1".into(),
        event: "approval.requested".into(),
        perm_id: "p1".into(),
        machine_id: "local".into(),
        provider: "claude".into(),
        seq: 42,
        ..Default::default()
    }
}

fn live() -> LiveActivityUpdate {
    LiveActivityUpdate {
        session_id: "s1".into(),
        status: "running".into(),
        step_text: "building".into(),
        ctx_pct: 31,
        elapsed_sec: 11,
        ..Default::default()
    }
}

fn config(dir: &TempDir, endpoint: &str) -> (NodeConfig, Vec<u8>) {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    (
        config_with_key(dir, endpoint, &key.serialize_pem()),
        key.public_key_raw().to_vec(),
    )
}

fn config_with_key(dir: &TempDir, endpoint: &str, pem: &str) -> NodeConfig {
    let path = dir.path().join("auth.p8");
    std::fs::write(&path, pem).unwrap();
    NodeConfig {
        apns_key_path: path.to_str().unwrap().into(),
        apns_key_id: "KEY".into(),
        apns_team_id: "TEAM".into(),
        apns_bundle_id: "app.test".into(),
        apns_endpoint: endpoint.into(),
        ..Default::default()
    }
}

fn verify(token: &str, public: &[u8]) -> i64 {
    let decode = |part| URL_SAFE_NO_PAD.decode(part).unwrap();
    let (input, signature) = token.rsplit_once('.').unwrap();
    let (header, claims) = input.split_once('.').unwrap();
    let signature = decode(signature);
    assert_eq!(signature.len(), 64);
    UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, public)
        .verify(input.as_bytes(), &signature)
        .unwrap();
    let header: Value = serde_json::from_slice(&decode(header)).unwrap();
    let claims: Value = serde_json::from_slice(&decode(claims)).unwrap();
    assert_eq!(header, json!({"alg":"ES256","kid":"KEY"}));
    assert_eq!(claims["iss"], "TEAM");
    claims["iat"].as_i64().unwrap()
}

#[test]
fn apns_apple_pkcs8_without_public_key_signs_es256() {
    // Synthetic P-256 scalar 1. The inner ECPrivateKey ends after the scalar,
    // omitting [1] publicKey. Its verification key is the standard generator.
    let pem = concat!(
        "-----BEGIN PRIVATE KEY-----\n",
        "MEECAQAwEwYHKoZIzj0CAQYIKoZIzj0DAQcEJzAlAgEBBCAAAAAAAAAAAAAAAAAA\n",
        "AAAAAAAAAAAAAAAAAAAAAAAAAQ==\n",
        "-----END PRIVATE KEY-----\n",
    );
    let generator = STANDARD.decode(
        "BGsX0fLhLEJH+Lzm5WOkQPJ3A32BLeszoPShOUXYmMKWT+NC4v4af5uO5+tKfA+eFivOM1drMV7Oy7ZAaDe/UfU=",
    ).unwrap();
    let dir = TempDir::new().unwrap();
    let cfg = config_with_key(&dir, "http://127.0.0.1", pem);
    let apns = apns::Apns::load(&cfg).unwrap().unwrap();
    assert_eq!(verify(&apns.jwt(1234).unwrap(), &generator), 1234);
}

#[tokio::test]
async fn apns_and_relay_reject_oversized_errors_and_redirects() {
    let (tx, mut paths) = mpsc::unbounded_channel();
    let router =
        Router::new().fallback(post(move |uri: Uri, Json(body): Json<Value>| async move {
            tx.send(uri.path().to_owned()).unwrap();
            let token = uri
                .path()
                .strip_prefix("/3/device/")
                .or_else(|| body["apnsToken"].as_str());
            match token {
                Some("limit" | "oversized") => {
                    // Valid rejection at 4096 bytes, then a single extra byte of JSON whitespace.
                    let mut first = br#"{"reason":"BadDeviceToken"}"#.to_vec();
                    first.resize(4096, b' ');
                    let mut chunks = vec![Ok::<_, std::io::Error>(first)];
                    if token == Some("oversized") {
                        chunks.push(Ok(vec![b' ']));
                    }
                    let body = Body::from_stream(futures_util::stream::iter(chunks));
                    (StatusCode::BAD_REQUEST, body).into_response()
                }
                Some("redirect") if uri.path() != "/destination" => (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(http::header::LOCATION, "/destination")],
                    Json(json!({"invalidToken":true})),
                )
                    .into_response(),
                _ => StatusCode::OK.into_response(),
            }
        }));
    let url = serve(router).await;
    let dir = TempDir::new().unwrap();
    let (mut cfg, _) = config(&dir, &url);
    cfg.push_relay_url = url;
    let client = PushClient::new(&cfg).unwrap();
    let apns = client.apns.as_ref().unwrap();
    let notification = alert();
    let message = Message::Alert(&notification);
    for (token, outcome) in [
        ("limit", Outcome::Invalid),
        ("oversized", Outcome::Failed),
        ("redirect", Outcome::Failed),
    ] {
        assert_eq!(
            apns.send(token, "production", message).await,
            outcome,
            "APNs {token}"
        );
        assert_eq!(paths.try_recv().unwrap(), format!("/3/device/{token}"));
        assert_eq!(
            client.relay(token, "production", message).await,
            outcome,
            "Relay {token}"
        );
        assert_eq!(paths.try_recv().unwrap(), "/v1/notify");
        assert!(paths.try_recv().is_err());
    }
}

#[tokio::test]
async fn apns_h2_signed_alert_live_and_per_token_rejections() {
    let dir = TempDir::new().unwrap();
    let (url, mut requests) = mock().await;
    let (cfg, public) = config(&dir, &url);
    let client = PushClient::new(&cfg).unwrap();
    let mut device = DeviceRecord {
        apns_token: "gone".into(),
        live_activity_token: "wrong-topic".into(),
        session_id: "s1".into(),
        ..Default::default()
    };
    let start = Utc::now().timestamp();
    let result = client.send(&device, &alert(), Some(&live())).await.invalid;
    assert!(result.apns && result.live);
    let mut calls = [requests.try_recv().unwrap(), requests.try_recv().unwrap()];
    calls.sort_by(|a, b| a.path.cmp(&b.path));
    let [alert_call, activity] = calls;
    for request in [&alert_call, &activity] {
        assert_eq!(request.version, Version::HTTP_2);
        assert_eq!(request.headers["apns-priority"], "10");
    }
    assert_eq!(alert_call.path, "/3/device/gone");
    assert_eq!(alert_call.headers["apns-topic"], "app.test");
    assert_eq!(alert_call.headers["apns-push-type"], "alert");
    assert_eq!(alert_call.body["aps"]["category"], "SILIGO_APPROVAL");
    assert_eq!(alert_call.body["aps"]["alert"]["body"], "Allow build?");
    assert_eq!(
        alert_call.body["siligo"],
        json!({
            "event":"approval.requested", "sessionId":"s1", "permId":"p1",
            "machineId":"local", "provider":"claude", "seq":42,
        })
    );
    assert_eq!(activity.path, "/3/device/wrong-topic");
    assert_eq!(
        activity.headers["apns-topic"],
        "app.test.push-type.liveactivity"
    );
    assert_eq!(activity.headers["apns-push-type"], "liveactivity");
    assert_eq!(activity.body["aps"]["event"], "update");
    assert_eq!(
        activity.body["aps"]["content-state"],
        json!({
            "ctxPct":31, "elapsedSec":11, "pendingAction":null, "status":"running", "stepText":"building"
        })
    );
    let auth = &alert_call.headers[AUTHORIZATION];
    assert_eq!(auth, &activity.headers[AUTHORIZATION]);
    let jwt = auth.to_str().unwrap().strip_prefix("Bearer ").unwrap();
    let issued = verify(jwt, &public);
    assert!((start..=Utc::now().timestamp()).contains(&issued));
    let apns = client.apns.as_ref().unwrap();
    assert_eq!(apns.jwt(issued + 2699).unwrap(), jwt);
    assert_eq!(
        verify(&apns.jwt(issued + 2700).unwrap(), &public),
        issued + 2700
    );

    device.apns_token = "keep".into();
    device.live_activity_token = "bad".into();
    let result = client
        .send(
            &device,
            &alert(),
            Some(&LiveActivityUpdate {
                event: "end".into(),
                ..live()
            }),
        )
        .await
        .invalid;
    assert!(!result.apns && result.live);
    assert!(
        std::iter::from_fn(|| requests.try_recv().ok()).any(|r| r.body["aps"]["event"] == "end")
    );
}

#[tokio::test]
async fn relay_bearer_payload_scoped_activity_and_bark() {
    let (url, mut requests) = mock().await;
    let cfg = NodeConfig {
        push_relay_url: format!("{url}/bridge/"),
        push_relay_token: "secret".into(),
        bark_url: format!("{url}/bark-key"),
        apns_sandbox: true,
        ..Default::default()
    };
    let client = PushClient::new(&cfg).unwrap();
    let mut device = DeviceRecord {
        apns_token: "old".into(),
        live_activity_token: "activity".into(),
        session_id: "other".into(),
        bark_url: format!("{url}/untrusted"),
        ..Default::default()
    };
    let rejected = client.send(&device, &alert(), Some(&live())).await.invalid;
    assert!(rejected.apns && !rejected.live);
    let req = requests.try_recv().unwrap();
    assert_eq!(req.path, "/bridge/v1/notify");
    assert_eq!(req.headers[AUTHORIZATION], "Bearer secret");
    assert_eq!(req.body["environment"], "sandbox");
    assert_eq!(req.body["notification"]["permId"], "p1");
    assert!(req.body["notification"].get("askId").is_none());
    assert!(requests.try_recv().is_err());
    device.environment = "production".into();
    device.apns_token.clear();
    assert!(!client.can_send(&device, "s1"));
    device.session_id = "s1".into();
    assert!(client.can_send(&device, "s1"));
    let rejected = client.send(&device, &alert(), Some(&live())).await.invalid;
    assert!(!rejected.apns && rejected.live);
    let req = requests.try_recv().unwrap();
    assert_eq!(req.body["environment"], "production");
    assert_eq!(req.body["liveActivityToken"], "activity");
    assert_eq!(req.body["update"]["stepText"], "building");
    assert_eq!(req.headers[AUTHORIZATION], "Bearer secret");
    device.apns_token = "retry".into();
    assert!(!client.send(&device, &alert(), None).await.invalid.apns);
    assert_eq!(requests.try_recv().unwrap().body["apnsToken"], "retry");
    assert!(client.has_bark());
    client.bark(&alert()).await;
    let req = requests.try_recv().unwrap();
    assert_eq!(req.path, "/bark-key");
    assert!(!req.headers.contains_key(AUTHORIZATION));
    assert_eq!(
        req.body,
        json!({
            "title":"Session","body":"Allow build?","group":"Nekox","url":"siligo://session/s1"
        })
    );
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn accepted_token_survives_conflicting_response_and_untrusted_paths_are_not_sent() {
    let dir = TempDir::new().unwrap();
    let (url, mut requests) = mock().await;
    let (mut cfg, _) = config(&dir, &url);
    cfg.push_relay_url = format!("{url}/bridge");
    let client = PushClient::new(&cfg).unwrap();
    let mut device = DeviceRecord {
        apns_token: "gone".into(),
        ..Default::default()
    };
    assert!(!client.send(&device, &alert(), None).await.invalid.apns);
    let mut paths = [
        requests.try_recv().unwrap().path,
        requests.try_recv().unwrap().path,
    ];
    paths.sort();
    assert_eq!(paths, ["/3/device/gone", "/bridge/v1/notify"]);
    device.environment = "unknown".into();
    assert!(!client.can_send(&device, "s1"));
    assert!(!client.send(&device, &alert(), None).await.invalid.apns);
    device.environment = "production".into();
    device.apns_token = "../foo?secret".into();
    assert!(!client.send(&device, &alert(), None).await.invalid.apns);
    assert!(requests.try_recv().is_err());
    cfg.bark_url = "http://example.invalid/secret".into();
    let diagnostic = PushClient::new(&cfg).err().unwrap();
    assert!(!format!("{diagnostic:?}").contains("secret"));
}

#[test]
fn only_a_configured_way_to_push_replaces_the_default_relay() {
    use axon_proto::config::DEFAULT_PUSH_RELAY_URL;
    assert_eq!(
        relay_endpoint(DEFAULT_PUSH_RELAY_URL).unwrap().as_str(),
        format!("{DEFAULT_PUSH_RELAY_URL}/v1/notify")
    );
    let relay = |cfg: &NodeConfig| cfg.push_relay().map(|(url, _)| url.to_owned());
    let dir = TempDir::new().unwrap();
    let (direct, _) = config(&dir, "http://127.0.0.1:1");
    assert_eq!(relay(&direct), None);
    let client = PushClient::new(&direct).unwrap();
    assert!(client.apns.is_some() && client.relay.is_none());

    let off = NodeConfig {
        push_relay_url: "off".into(),
        ..Default::default()
    };
    assert!(!PushClient::new(&off).unwrap().has_device_backend());
    assert!(super::super::setup(&off).unwrap().0.is_none());

    let own = NodeConfig {
        push_relay_url: "http://127.0.0.1:1/x".into(),
        push_relay_token: "secret".into(),
        ..Default::default()
    };
    let client = PushClient::new(&own).unwrap();
    assert_eq!(
        client.relay.unwrap().as_str(),
        "http://127.0.0.1:1/x/v1/notify"
    );
    assert_eq!(client.relay_token, "secret");

    // The queue exists by default, so that a phone gets its notifications.
    let default = NodeConfig::default();
    assert_eq!(relay(&default).as_deref(), Some(DEFAULT_PUSH_RELAY_URL));
    assert!(super::super::setup(&default).unwrap().0.is_some());
    // But no test sends any there.
    assert!(!PushClient::new(&default).unwrap().has_device_backend());
}

#[tokio::test]
async fn a_limit_pauses_one_device_token_and_never_removes_it() {
    let (tx, mut calls) = mpsc::unbounded_channel();
    let router = Router::new().fallback(post(
        move |headers: HeaderMap, Json(body): Json<Value>| async move {
            let token = body["apnsToken"]
                .as_str()
                .or(body["liveActivityToken"].as_str())
                .unwrap()
                .to_owned();
            tx.send((token.clone(), headers.contains_key(AUTHORIZATION)))
                .unwrap();
            // Even a body that calls the token invalid does not count.
            let refusal = Json(json!({"error":"daily_limit","invalidToken":true,"apnsStatus":410}));
            match token.as_str() {
                "full" => (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(http::header::RETRY_AFTER, "3600")],
                    refusal,
                )
                    .into_response(),
                "forever" => (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(http::header::RETRY_AFTER, u64::MAX.to_string())],
                    refusal,
                )
                    .into_response(),
                "vague" => (StatusCode::TOO_MANY_REQUESTS, refusal).into_response(),
                _ => StatusCode::OK.into_response(),
            }
        },
    ));
    let cfg = NodeConfig {
        push_relay_url: serve(router).await,
        ..Default::default()
    };
    let client = PushClient::new(&cfg).unwrap();
    let device = |apns: &str, live: &str| DeviceRecord {
        apns_token: apns.into(),
        live_activity_token: live.into(),
        ..Default::default()
    };
    let mut sent = async |apns: &str, activity: &str| {
        let gone = client
            .send(&device(apns, activity), &alert(), Some(&live()))
            .await
            .invalid;
        assert!(!gone.apns && !gone.live, "{apns} {activity}");
        let mut tokens = Vec::new();
        while let Ok((token, authorized)) = calls.try_recv() {
            assert!(!authorized);
            tokens.push(token);
        }
        tokens.sort();
        tokens
    };
    // One request, no second try. The other token of the phone goes on.
    assert_eq!(sent("full", "activity").await, ["activity", "full"]);
    assert_eq!(sent("full", "activity").await, ["activity"]);
    assert_eq!(sent("other", "").await, ["other"]);
    assert_eq!(sent("forever", "").await, ["forever"]);
    assert!(sent("forever", "").await.is_empty());
    // Without a time to wait for, the next notification may try.
    assert_eq!(sent("vague", "").await, ["vague"]);
    assert_eq!(sent("vague", "").await, ["vague"]);
}

#[tokio::test]
async fn only_what_never_got_a_connection_counts_as_unsent() {
    const NOTHING: Parts = Parts {
        alert: false,
        live: false,
    };
    const ALL: Parts = Parts {
        alert: true,
        live: true,
    };
    let device = DeviceRecord {
        apns_token: "phone".into(),
        live_activity_token: "activity".into(),
        ..Default::default()
    };
    let unsent = async |cfg: &NodeConfig| {
        let client = PushClient::new(cfg).unwrap();
        client.send(&device, &alert(), Some(&live())).await.unsent
    };
    let relay = |url: String| NodeConfig {
        push_relay_url: url,
        ..Default::default()
    };
    // Bound, so that nobody else gets the port, but without a listener.
    let closed = tokio::net::TcpSocket::new_v4().unwrap();
    closed.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let refused = format!("http://{}", closed.local_addr().unwrap());
    assert_eq!(unsent(&relay(refused.clone())).await, ALL);
    assert_eq!(unsent(&relay("https://relay.invalid".into())).await, ALL);

    // It takes the connection and never answers in TLS.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", silent.local_addr().unwrap());
    assert_eq!(unsent(&relay(url)).await, ALL);

    // It takes the request and hangs up, so it may have passed it on.
    let rude = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", rude.local_addr().unwrap());
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        while let Ok((mut socket, _)) = rude.accept().await {
            let _ = socket.read(&mut [0; 64]).await;
        }
    });
    assert_eq!(unsent(&relay(url)).await, NOTHING);
    for status in [400, 429, 500, 503] {
        let code = StatusCode::from_u16(status).unwrap();
        let url = serve(Router::new().fallback(post(move || async move { code }))).await;
        assert_eq!(unsent(&relay(url)).await, NOTHING, "{status}");
    }

    let dir = TempDir::new().unwrap();
    let (direct, _) = config(&dir, &refused);
    assert_eq!(unsent(&direct).await, ALL);
    let url = serve(Router::new().fallback(post(|| async { StatusCode::OK }))).await;
    let error =
        serve(Router::new().fallback(post(|| async { StatusCode::INTERNAL_SERVER_ERROR }))).await;
    // Nobody knows about the other way.
    let unclear = NodeConfig {
        push_relay_url: error,
        ..direct.clone()
    };
    assert_eq!(unsent(&unclear).await, NOTHING);
    // It has arrived there.
    let both = NodeConfig {
        push_relay_url: url.clone(),
        bark_url: refused,
        ..direct
    };
    assert_eq!(unsent(&both).await, NOTHING);
    assert!(PushClient::new(&both).unwrap().bark(&alert()).await);
    let bark = NodeConfig {
        bark_url: url,
        ..Default::default()
    };
    assert!(!PushClient::new(&bark).unwrap().bark(&alert()).await);
}
