//! Daemon API client supporting local Unix sockets and direct remote HTTPS/WSS/QUIC endpoints.
use crate::{Create, attach::AttachEndpoint, field};
use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::{PaneKey, validate_node_name},
    language::Language,
    layout::SplitAxis,
    topology::TopologyResponse,
    v2::{InvokeError, InvokeOutcome, InvokeRequest},
};
use reqwest::{
    Client, Method, StatusCode,
    header::{AUTHORIZATION, HeaderValue},
    multipart::Form,
};
use serde_json::{Value, json};
use std::{env, fmt, path::Path, time::Duration};
use url::Url;

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Endpoint {
    Local {
        socket: String,
        fallback_token: Option<String>,
    },
    Remote {
        base_url: String,
        token: Option<String>,
        quic_addr: Option<String>,
    },
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local {
                socket,
                fallback_token,
            } => f
                .debug_struct("Local")
                .field("socket", socket)
                .field("has_fallback_token", &fallback_token.is_some())
                .finish(),
            Self::Remote {
                base_url,
                token,
                quic_addr,
            } => f
                .debug_struct("Remote")
                .field("base_url", base_url)
                .field("has_token", &token.is_some())
                .field("quic_addr", quic_addr)
                .finish(),
        }
    }
}

pub(crate) fn validate_remote_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    ensure!(!trimmed.is_empty(), "empty remote --url");
    let parsed = Url::parse(trimmed).context("invalid remote --url")?;
    ensure!(
        matches!(parsed.scheme(), "http" | "https")
            && parsed.host_str().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.query().is_none()
            && parsed.fragment().is_none(),
        "remote --url must be an http(s)://host[:port] URL without credentials, query or fragment"
    );
    Ok(trimmed.to_owned())
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_endpoint_with<F>(
    cli_url: Option<&str>,
    cli_token: Option<&str>,
    cli_quic_addr: Option<&str>,
    cli_config: Option<&Path>,
    env_url: Option<&str>,
    env_token: Option<&str>,
    env_quic_addr: Option<&str>,
    env_sock: Option<&str>,
    load_local: F,
) -> Result<Endpoint>
where
    F: FnOnce(Option<&Path>) -> Result<(String, Option<String>)>,
{
    let explicit_url = non_empty(cli_url);
    let ambient_url = non_empty(env_url);
    let explicit_sock = non_empty(env_sock);
    let use_remote = explicit_url.is_some()
        || (ambient_url.is_some() && explicit_sock.is_none() && cli_config.is_none());
    if use_remote {
        let raw_url = explicit_url.or(ambient_url).expect("checked above");
        let base_url = validate_remote_url(&raw_url)?;
        let token = non_empty(cli_token).or_else(|| non_empty(env_token));
        let quic_addr = non_empty(cli_quic_addr).or_else(|| non_empty(env_quic_addr));
        return Ok(Endpoint::Remote {
            base_url,
            token,
            quic_addr,
        });
    }
    if let Some(socket) = explicit_sock
        && cli_config.is_none()
    {
        return Ok(Endpoint::Local {
            socket,
            fallback_token: None,
        });
    }
    let (socket, fallback_token) = load_local(cli_config)?;
    Ok(Endpoint::Local {
        socket,
        fallback_token,
    })
}

pub(crate) fn resolve_endpoint(
    cli_url: Option<&str>,
    cli_token: Option<&str>,
    cli_quic_addr: Option<&str>,
    cli_config: Option<&Path>,
) -> Result<Endpoint> {
    let env_url = env::var("AXON_URL").ok();
    let env_token = env::var("AXON_TOKEN").ok();
    let env_quic_addr = env::var("AXON_QUIC_ADDR").ok();
    let env_sock = env::var("AXON_SOCK").ok();
    resolve_endpoint_with(
        cli_url,
        cli_token,
        cli_quic_addr,
        cli_config,
        env_url.as_deref(),
        env_token.as_deref(),
        env_quic_addr.as_deref(),
        env_sock.as_deref(),
        |cfg_path| {
            let (cfg, _) = axon_mesh::load_config(cfg_path)?;
            let tok = (!cfg.auth_token.is_empty()).then_some(cfg.auth_token);
            Ok((cfg.unix_socket, tok))
        },
    )
}

/// The creation succeeded, so the caller can still identify the pane.
#[derive(Debug)]
pub(crate) struct NamePatchFailed(pub PaneKey);

impl fmt::Display for NamePatchFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "created {} but could not set its display name", self.0)
    }
}

#[derive(Debug)]
pub(crate) struct NotFound(pub(crate) String);

impl fmt::Display for NotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", StatusCode::NOT_FOUND, self.0)
    }
}

/// Explicit non-2xx HTTP rejection returned by the daemon (request was
/// received and rejected without creating a pane).
#[derive(Debug)]
pub(crate) struct HttpError {
    pub status: StatusCode,
    pub body: String,
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.status, self.body)
    }
}

impl std::error::Error for HttpError {}

pub(crate) struct ApiClient {
    http: Client,
    endpoint: Endpoint,
}

impl ApiClient {
    pub(crate) fn new(endpoint: Endpoint) -> Result<Self> {
        let http = match &endpoint {
            Endpoint::Local { socket, .. } => Client::builder()
                .unix_socket(socket.clone())
                .timeout(Duration::from_secs(35))
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            Endpoint::Remote { .. } => axon_mesh::http_client_builder()?
                .timeout(Duration::from_secs(35))
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        };
        Ok(Self { http, endpoint })
    }

    pub(crate) fn is_remote(&self) -> bool {
        matches!(self.endpoint, Endpoint::Remote { .. })
    }

    pub(crate) fn attach_endpoint(&self) -> AttachEndpoint {
        match &self.endpoint {
            Endpoint::Local { socket, .. } => AttachEndpoint::Unix {
                socket: socket.clone(),
            },
            Endpoint::Remote {
                base_url,
                token,
                quic_addr,
            } => AttachEndpoint::Remote {
                base_url: base_url.clone(),
                token: token.clone(),
                quic_addr: quic_addr.clone(),
            },
        }
    }

    fn base_url(&self) -> &str {
        match &self.endpoint {
            Endpoint::Local { .. } => "http://localhost",
            Endpoint::Remote { base_url, .. } => base_url,
        }
    }

    fn bearer(&self) -> Option<&str> {
        match &self.endpoint {
            Endpoint::Local { .. } => None,
            Endpoint::Remote { token, .. } => token.as_deref(),
        }
    }

    fn build_request(
        &self,
        method: Method,
        path: &str,
        token_override: Option<&str>,
    ) -> Result<reqwest::RequestBuilder> {
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.base_url()));
        if let Some(tok) = token_override.or_else(|| self.bearer()) {
            let mut value = HeaderValue::from_str(&format!("Bearer {tok}"))
                .context("invalid bearer token header")?;
            value.set_sensitive(true);
            req = req.header(AUTHORIZATION, value);
        }
        Ok(req)
    }

    pub(crate) async fn request(&self, method: Method, path: &str, data: Value) -> Result<Value> {
        let mut req = self.build_request(method, path, None)?;
        if !data.is_null() {
            req = req.json(&data);
        }
        Self::response(req.send().await.map_err(|e| self.no_answer(e))?).await
    }

    /// Calls a control-plane endpoint under `/v1{sub_path}` (remote) or
    /// `/internal/cli{sub_path}` (local UDS, falling back to `/v1{sub_path}`
    /// if talking to an older un-restarted local daemon).
    pub(crate) async fn control_request(
        &self,
        method: Method,
        sub_path: &str,
        data: Value,
    ) -> Result<Value> {
        match &self.endpoint {
            Endpoint::Remote { .. } => self.request(method, &format!("/v1{sub_path}"), data).await,
            Endpoint::Local {
                socket,
                fallback_token,
            } => {
                let mut req =
                    self.build_request(method.clone(), &format!("/internal/cli{sub_path}"), None)?;
                if !data.is_null() {
                    req = req.json(&data);
                }
                let res = req.send().await.map_err(|e| self.no_answer(e))?;
                // Old daemons have no private route (empty 404). A JSON 404
                // is an application error, not a reason to replay a mutation.
                if res.status() == StatusCode::NOT_FOUND {
                    let body = res.text().await?;
                    if !body.is_empty() {
                        bail!(NotFound(body));
                    }
                    let lazy_token;
                    let token = match fallback_token.as_deref() {
                        Some(tok) => Some(tok),
                        None => {
                            lazy_token = fallback_token_for_socket(socket);
                            lazy_token.as_deref()
                        }
                    };
                    let mut fallback =
                        self.build_request(method, &format!("/v1{sub_path}"), token)?;
                    if !data.is_null() {
                        fallback = fallback.json(&data);
                    }
                    return Self::response(fallback.send().await.map_err(|e| self.no_answer(e))?)
                        .await;
                }
                Self::response(res).await
            }
        }
    }

    pub(crate) async fn response(res: reqwest::Response) -> Result<Value> {
        let status = res.status();
        let body = res.text().await?;
        if status == StatusCode::NOT_FOUND {
            bail!(NotFound(body));
        }
        if !status.is_success() {
            bail!(HttpError { status, body });
        }
        Ok(serde_json::from_str(&body)?)
    }

    pub(crate) async fn get(&self, path: &str) -> Result<Value> {
        self.request(Method::GET, path, Value::Null).await
    }

    pub(crate) async fn post(&self, path: &str, body: Value) -> Result<Value> {
        self.request(Method::POST, path, body).await
    }

    /// None of an older daemon, which stops if it cannot listen.
    pub(crate) async fn listener_problems(&self) -> Vec<String> {
        if self.is_remote() {
            return Vec::new();
        }
        let asked = tokio::time::timeout(Duration::from_secs(3), self.get("/internal/listeners"));
        let Ok(Ok(listeners)) = asked.await else {
            return Vec::new();
        };
        let text = |listener: &Value| {
            let problem = listener["problem"].as_str()?;
            let address = listener["address"].as_str()?;
            Some(format!("Axon is not listening on {address}: {problem}"))
        };
        crate::rows(&listeners).filter_map(text).collect()
    }

    /// Of the texts for the user. None of an older daemon.
    async fn language(&self) -> Option<Language> {
        let asked = tokio::time::timeout(Duration::from_secs(3), self.get("/internal/language"));
        serde_json::from_value(asked.await.ok()?.ok()?).ok()
    }

    fn no_answer(&self, error: reqwest::Error) -> anyhow::Error {
        match &self.endpoint {
            Endpoint::Local { socket, .. } if error.is_connect() => anyhow::anyhow!(
                "Axon is not running on this machine: nothing answers on {socket}.\n{}",
                crate::service::how_to_start()
            ),
            _ => sanitize_reqwest_error(error),
        }
    }

    pub(crate) async fn node_id(&self) -> Result<String> {
        if !self.is_remote() {
            return Ok(serde_json::from_value(self.get("/internal/node").await?)?);
        }
        let views = self.get("/v1/panes").await?;
        if let Some(id) = views
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|v| v["nodeId"].as_str())
            .filter(|s| !s.is_empty())
        {
            return Ok(id.to_owned());
        }
        let topo = self.topology().await?;
        topo.hosts
            .first()
            .map(|h| h.id.clone())
            .context("could not determine remote daemon node ID")
    }

    pub(crate) async fn topology(&self) -> Result<TopologyResponse> {
        let value = self
            .control_request(Method::GET, "/topology", Value::Null)
            .await?;
        Ok(serde_json::from_value(value)?)
    }

    pub(crate) async fn local_topology(&self) -> Result<TopologyResponse> {
        let value = self
            .control_request(Method::GET, "/topology?local=1", Value::Null)
            .await?;
        Ok(serde_json::from_value(value)?)
    }

    pub(crate) async fn agent_session(&self, body: Value) -> Result<Value> {
        let path = if self.is_remote() {
            "/v1/agent/session"
        } else {
            "/internal/session"
        };
        self.post(path, body).await
    }

    pub(crate) async fn agent_send_multipart(&self, form: Form) -> Result<Value> {
        let path = if self.is_remote() {
            "/v1/agent/send"
        } else {
            "/internal/send"
        };
        let req = self
            .build_request(Method::POST, path, None)?
            .timeout(Duration::from_secs(60))
            .multipart(form);
        Self::response(req.send().await.map_err(|e| self.no_answer(e))?).await
    }

    /// Asks an adapter to do something. Not repeated, whatever happens.
    pub(crate) async fn invoke(&self, request: &InvokeRequest) -> Result<InvokeOutcome> {
        ensure!(
            !self.is_remote(),
            "this goes through the Axon daemon of this machine. Leave out --url and unset AXON_URL"
        );
        // The daemons on the way give up before, and say why.
        let limit = Duration::from_millis(request.timeout_ms) + Duration::from_secs(20);
        let sent = self
            .build_request(Method::POST, "/internal/invoke", None)?
            .timeout(limit)
            .json(request)
            .send()
            .await;
        let lost = |_| {
            InvokeOutcome::Error(InvokeError {
                code: "unknown".into(),
                message: "the connection to the Axon daemon was lost".into(),
            })
        };
        let response = match sent {
            Ok(response) => response,
            Err(error) if error.is_connect() => return Err(self.no_answer(error)),
            Err(error) => return Ok(lost(error)),
        };
        let status = response.status();
        if status.is_success() {
            return Ok(response.json().await.unwrap_or_else(lost));
        }
        let body = response.text().await.unwrap_or_default();
        ensure!(
            status != StatusCode::NOT_FOUND || !body.is_empty(),
            "the Axon daemon of this machine is too old for this"
        );
        let text = serde_json::from_str::<Value>(&body)
            .ok()
            .and_then(|body| body["error"].as_str().map(str::to_owned));
        bail!(text.unwrap_or_else(|| format!("{status} {body}")))
    }

    pub(crate) async fn resolve_parent(
        &self,
        local_node: &str,
        parent: Option<&str>,
        standalone: bool,
        cached_topo: Option<&TopologyResponse>,
    ) -> Result<Option<PaneKey>> {
        if standalone {
            return Ok(None);
        }
        if let Some(raw) = parent {
            if let Ok(key) = raw.trim().parse::<PaneKey>() {
                return Ok(Some(key));
            }
            let owned;
            let topo = match cached_topo {
                Some(t) => t,
                None => {
                    owned = self.topology().await?;
                    &owned
                }
            };
            return Ok(Some(crate::target::resolve_pane_target(
                raw, local_node, topo,
            )?));
        }
        let env_key = env::var("AXON_PANE_KEY").ok();
        let env_id = env::var("AXON_PANE_ID").ok();
        Ok(resolve_parent_from_env(
            local_node,
            env_key.as_deref(),
            env_id.as_deref(),
        ))
    }

    pub(crate) async fn create(
        &self,
        local_node: &str,
        c: Create,
        cmd: Option<String>,
        argv: Option<Vec<String>>,
    ) -> Result<PaneKey> {
        let target_host = target_host(local_node, c.host.as_deref())?;
        if target_host == local_node {
            let parent_pane_key = self
                .resolve_parent(local_node, c.parent.as_deref(), c.standalone, None)
                .await?;
            let dir = if self.is_remote() {
                c.cwd
            } else {
                Some(local_cwd(c.cwd)?)
            };
            let mut request = json!({
                "session": c.session, "window": c.window, "cwd": dir,
                "command": cmd, "argv": argv
            });
            if let Some(name) = c.name {
                request["name"] = json!(name);
            }
            if let Some(parent) = parent_pane_key {
                request["parentPaneKey"] = json!(parent);
            }
            let pane = self.post("/v1/panes", request).await?;
            return Ok(serde_json::from_value(pane["paneKey"].clone())?);
        }
        // A remote name is patched separately. Reject invalid input before
        // starting a process that the caller would then have to clean up.
        let name = patch_name(c.name.as_deref())?;
        let command = match (cmd, argv) {
            (Some(c), None) => Some(c),
            (None, Some(args)) => Some(shell_join_exec(&args)?),
            (None, None) => None,
            (Some(_), Some(_)) => bail!("cannot specify both command and argv"),
        };
        let topo = self.topology().await?;
        let parent_pane_key = self
            .resolve_parent(local_node, c.parent.as_deref(), c.standalone, Some(&topo))
            .await?;
        let plan = plan_remote_create(
            &topo,
            &target_host,
            c.session.as_deref(),
            c.window.clone(),
            command,
            c.cwd,
            parent_pane_key,
        )?;
        let pane = self
            .control_request(Method::POST, &plan.sub_path, plan.body)
            .await?;
        self.finish_creation(pane, name, c.window.as_deref()).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn split_pane(
        &self,
        local_node: &str,
        target: &PaneKey,
        axis: SplitAxis,
        cwd: Option<String>,
        argv: Option<Vec<String>>,
        name: Option<String>,
        parent: Option<&str>,
        standalone: bool,
    ) -> Result<PaneKey> {
        let name = patch_name(name.as_deref())?;
        let cwd = if target.node_id() == local_node && !self.is_remote() {
            Some(local_cwd(cwd)?)
        } else {
            cwd
        };
        let parent_pane_key = self
            .resolve_parent(local_node, parent, standalone, None)
            .await?;
        let command = argv.map(|a| shell_join_exec(&a)).transpose()?;
        let mut body = json!({"axis": axis, "cwd": cwd, "command": command});
        if let Some(display_name) = name {
            body["displayName"] = json!(display_name);
        }
        if let Some(parent_key) = parent_pane_key {
            body["parentPaneKey"] = json!(parent_key);
        }
        let pane = self
            .control_request(Method::POST, &format!("/panes/{target}/split"), body)
            .await?;
        let remaining_name = name
            .filter(|expected| pane.get("displayName").and_then(Value::as_str) != Some(*expected));
        self.finish_creation(pane, remaining_name, None).await
    }

    async fn finish_creation(
        &self,
        pane: Value,
        name: Option<&str>,
        window: Option<&str>,
    ) -> Result<PaneKey> {
        let key: PaneKey = serde_json::from_value(pane["paneKey"].clone())?;
        if let Some(name) = name {
            // Preserve an explicit --window when the owner mirrors displayName
            // into a single-pane window. Splits never rename the shared window.
            let mut patch = json!({"displayName": name});
            if let Some(window) = window {
                patch["windowName"] = json!(window.trim());
            }
            self.control_request(Method::PATCH, &format!("/panes/{key}"), patch)
                .await
                .with_context(|| NamePatchFailed(key.clone()))?;
        }
        Ok(key)
    }
}

/// Why a program that the user has started is not there.
impl ApiClient {
    pub(crate) async fn check_start(&self, local_node: &str, key: &PaneKey) -> Result<()> {
        let path = format!("/panes/{key}/early-end");
        let asked = self.control_request(Method::GET, &path, Value::Null);
        // An older daemon does not know, and the pane is there in any case.
        let Ok(Ok(ending)) = tokio::time::timeout(Duration::from_secs(3), asked).await else {
            return Ok(());
        };
        let code = ending["exitCode"].as_i64();
        if ending.is_null() || code == Some(0) {
            return Ok(());
        }
        let output = ending["lastOutput"].as_str().unwrap_or_default();
        // The shell names what it has not found, which can be a later command.
        if code == Some(127)
            && let Some(program) = missing_command(output)
        {
            bail!(not_found(
                program,
                self.is_remote() || key.node_id() != local_node
            ));
        }
        let how = match code {
            Some(code) => format!("with exit code {code}"),
            None => format!("by {}", field(&ending, "exitReason")),
        };
        let output = match output.is_empty() {
            true => "It printed nothing.",
            false => output,
        };
        bail!("The program ended right after its start, {how}. The window is closed.\n{output}")
    }

    /// The daemon's reason instead of its whole answer.
    pub(crate) fn explain_start(
        &self,
        error: anyhow::Error,
        program: &str,
        is_local: bool,
    ) -> anyhow::Error {
        let answer = error.downcast_ref::<HttpError>();
        let answer = answer.and_then(|e| serde_json::from_str::<Value>(&e.body).ok());
        let Some(answer) = answer.filter(|answer| answer["createOutcome"] == "not_created") else {
            return error;
        };
        let reason = field(&answer, "error");
        match reason.ends_with("command not found") {
            true => anyhow::anyhow!(not_found(program, self.is_remote() || !is_local)),
            false => anyhow::anyhow!("Nothing was started: {reason}"),
        }
    }
}

/// `sh: line 1: claude: command not found`, or without `command`, or from zsh
/// `zsh:1: command not found: claude`. No file name: another PATH does not help.
fn missing_command(output: &str) -> Option<&str> {
    let mut lines = output.lines().rev().map(str::trim_end);
    let name = lines.find_map(|line| {
        if let Some((_, name)) = line.split_once(": command not found: ") {
            return Some(name);
        }
        let said = line.strip_suffix("not found")?.trim_end();
        let said = said.trim_end_matches("command").trim_end();
        said.strip_suffix(':')?.rsplit(": ").next()
    })?;
    Some(name).filter(|name| !name.is_empty() && !name.contains(['/', ' ']))
}

fn not_found(program: &str, is_remote: bool) -> String {
    let words = program.split_whitespace();
    let mut words = words.skip_while(|word| *word == "exec" || word.contains('='));
    let program = words.next().unwrap_or(program);
    let path = std::env::var_os("PATH").unwrap_or_default();
    let is_here = !is_remote
        && !program.contains('/')
        && std::env::split_paths(&path).any(|dir| dir.join(program).is_file());
    match is_here {
        true => format!(
            "{program}: command not found. Your shell finds it, but Axon still uses an older PATH. \
             To update it: axon service install"
        ),
        false => format!(
            "{program}: command not found. If you have just installed it, open a new terminal \
             on that machine and run: axon service install"
        ),
    }
}

pub(crate) fn target_host(local_node: &str, host: Option<&str>) -> Result<String> {
    let Some(raw) = host else {
        return Ok(local_node.to_owned());
    };
    let normalized = raw.trim().to_ascii_lowercase();
    validate_node_name(&normalized)?;
    Ok(normalized)
}

fn patch_name(raw: Option<&str>) -> Result<Option<&str>> {
    let name = raw.map(|s| trimmed_remote_name(s, "--name")).transpose()?;
    if let Some(name) = name {
        ensure!(name.chars().count() <= 128, "invalid --name");
    }
    Ok(name)
}

fn same_socket_path(a: &str, b: &str) -> bool {
    let ea = axon_mesh::expand(a).unwrap_or_else(|_| a.to_owned());
    let eb = axon_mesh::expand(b).unwrap_or_else(|_| b.to_owned());
    if ea == eb {
        return true;
    }
    matches!(
        (std::fs::canonicalize(&ea), std::fs::canonicalize(&eb)),
        (Ok(ca), Ok(cb)) if ca == cb
    )
}

fn fallback_token_for_socket_with<F>(socket: &str, load: F) -> Option<String>
where
    F: FnOnce() -> Result<(String, Option<String>)>,
{
    let (cfg_sock, tok) = load().ok()?;
    let tok = tok.filter(|t| !t.is_empty())?;
    same_socket_path(&cfg_sock, socket).then_some(tok)
}

fn fallback_token_for_socket(socket: &str) -> Option<String> {
    fallback_token_for_socket_with(socket, || {
        let (cfg, _) = axon_mesh::load_config(None)?;
        let tok = (!cfg.auth_token.is_empty()).then_some(cfg.auth_token);
        Ok((cfg.unix_socket, tok))
    })
}

/// What keeps other machines out of a running daemon, for the user, and the language
/// that it uses.
pub(crate) fn state_of_daemon(socket: &str) -> (Vec<String>, Option<Language>) {
    let ask = || -> Result<_> {
        let api = ApiClient::new(Endpoint::Local {
            socket: socket.to_owned(),
            fallback_token: None,
        })?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        Ok(runtime.block_on(async { (api.listener_problems().await, api.language().await) }))
    };
    ask().unwrap_or_default()
}

fn sanitize_reqwest_error(err: reqwest::Error) -> anyhow::Error {
    // reqwest::Error displays the URL and transport reason, never headers;
    // still wrap via without_url if needed to be extra conservative.
    anyhow::anyhow!("{}", err)
}

fn local_cwd(dir: Option<String>) -> Result<String> {
    match dir {
        Some(p) => axon_mesh::expand(&p),
        None => Ok(env::current_dir()?.to_str().context("invalid cwd")?.into()),
    }
}

pub(crate) fn shell_join_exec(argv: &[String]) -> Result<String> {
    ensure!(!argv.is_empty(), "command cannot be empty");
    let mut out = String::from("exec");
    for arg in argv {
        ensure!(!arg.contains('\0'), "command argument contains NUL byte");
        out.push(' ');
        out.push('\'');
        for ch in arg.chars() {
            if ch == '\'' {
                out.push_str("'\\''");
            } else {
                out.push(ch);
            }
        }
        out.push('\'');
    }
    Ok(out)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RemoteCreatePlan {
    pub(crate) sub_path: String,
    pub(crate) body: Value,
}

fn trimmed_remote_name<'a>(raw: &'a str, flag: &str) -> Result<&'a str> {
    let name = raw.trim();
    ensure!(
        !name.is_empty() && !raw.chars().any(char::is_control),
        "invalid {flag}"
    );
    Ok(name)
}

pub(crate) fn resolve_parent_from_env(
    local_node: &str,
    env_pane_key: Option<&str>,
    env_pane_id: Option<&str>,
) -> Option<PaneKey> {
    if let Some(raw) = env_pane_key.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(key) = raw.parse::<PaneKey>()
    {
        return Some(key);
    }
    if let Some(raw) = env_pane_id.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(key) = PaneKey::new(local_node, axon_proto::topology::PaneBackend::Native, raw)
    {
        return Some(key);
    }
    None
}

pub(crate) fn plan_remote_create(
    topo: &TopologyResponse,
    target_host: &str,
    session: Option<&str>,
    window: Option<String>,
    command: Option<String>,
    cwd: Option<String>,
    parent_pane_key: Option<PaneKey>,
) -> Result<RemoteCreatePlan> {
    let desired = trimmed_remote_name(session.unwrap_or("default"), "--session")?;
    let window = window
        .as_deref()
        .map(|raw| trimmed_remote_name(raw, "--window"))
        .transpose()?;
    let host_sessions: Vec<_> = topo
        .sessions
        .iter()
        .filter(|s| s.host_id == target_host)
        .collect();
    let existing = if let Some(exact) = host_sessions.iter().find(|s| s.session_id == desired) {
        Some(*exact)
    } else {
        let mut by_name: Vec<_> = host_sessions
            .iter()
            .copied()
            .filter(|s| s.name == desired)
            .collect();
        if by_name.iter().any(|s| s.window_count > 0) {
            by_name.retain(|s| s.window_count > 0);
        }
        match by_name.len() {
            0 => None,
            1 => Some(by_name[0]),
            n => {
                let mut msg = format!(
                    "ambiguous session '{desired}' on host '{target_host}' matches {n} sessions:"
                );
                for s in by_name {
                    msg.push_str(&format!(
                        "\n  {}  {} ({} windows)",
                        s.session_id, s.name, s.window_count
                    ));
                }
                bail!("{msg}");
            }
        }
    };
    // Nobody gives a session such a name: it is the ID of one that is closed by now.
    // Its host knows it.
    let old_id = uuid::Uuid::parse_str(desired).is_ok_and(|id| id.to_string() == desired);
    let existing = existing.map(|s| s.session_id.clone());
    if let Some(id) = existing.or_else(|| old_id.then(|| desired.to_string())) {
        let mut body = serde_json::Map::new();
        if let Some(name) = window {
            body.insert("name".into(), json!(name));
        }
        if let Some(cmd) = command {
            body.insert("command".into(), json!(cmd));
        }
        if let Some(dir) = cwd {
            body.insert("cwd".into(), json!(dir));
        }
        if let Some(parent) = parent_pane_key {
            body.insert("parentPaneKey".into(), json!(parent));
        }
        Ok(RemoteCreatePlan {
            sub_path: format!("/machines/{target_host}/sessions/{id}/windows"),
            body: Value::Object(body),
        })
    } else {
        let mut body = serde_json::Map::new();
        body.insert("name".into(), json!(desired));
        if let Some(w) = window {
            body.insert("windowName".into(), json!(w));
        }
        if let Some(cmd) = command {
            body.insert("command".into(), json!(cmd));
        }
        if let Some(dir) = cwd {
            body.insert("cwd".into(), json!(dir));
        }
        if let Some(parent) = parent_pane_key {
            body.insert("parentPaneKey".into(), json!(parent));
        }
        Ok(RemoteCreatePlan {
            sub_path: format!("/machines/{target_host}/sessions"),
            body: Value::Object(body),
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axon_proto::topology::SessionSummary;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::UnixListener,
    };

    // Script exact requests over a private socket. Close-delimited responses
    // deliberately have no Content-Length, including the legacy empty 404.
    pub(crate) async fn with_responses<T>(
        responses: &[(&str, &str, &str)],
        request: impl AsyncFnOnce(&ApiClient) -> Result<T>,
    ) -> Result<T> {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("test.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let api = ApiClient::new(Endpoint::Local {
            socket: socket.to_str().unwrap().into(),
            fallback_token: Some("test-token".into()),
        })
        .unwrap();
        let mut steps = responses.iter();
        let serve = async {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                let &(expected, status, body) = steps.next().expect("unexpected replay");
                assert_eq!(line, format!("{expected} HTTP/1.1\r\n"));
                let mut length = 0;
                loop {
                    line.clear();
                    assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                reader.read_exact(&mut vec![0; length]).await.unwrap();
                let reply = format!("HTTP/1.1 {status}\r\nConnection: close\r\n\r\n{body}");
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        };
        let result = tokio::select! {
            result = request(&api) => result,
            _ = serve => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("control request stalled"),
        };
        assert_eq!(steps.len(), 0, "missing requests: {steps:?}");
        result
    }

    #[tokio::test]
    async fn control_falls_back_only_for_an_empty_private_404_without_length() {
        let private = "POST /internal/cli/panes/a:p1/split";
        let request = async |api: &ApiClient| {
            api.control_request(
                Method::POST,
                "/panes/a:p1/split",
                json!({"axis": "horizontal"}),
            )
            .await
        };
        let response = with_responses(
            &[
                (private, "404 Not Found", ""),
                (
                    "POST /v1/panes/a:p1/split",
                    "200 OK",
                    r#"{"paneKey":"a:p2"}"#,
                ),
            ],
            request,
        )
        .await
        .unwrap();
        assert_eq!(response["paneKey"], "a:p2");

        let body = r#"{"error":"pane missing"}"#;
        let err = with_responses(&[(private, "404 Not Found", body)], request)
            .await
            .unwrap_err();
        assert_eq!(err.downcast_ref::<NotFound>().unwrap().0, body);
    }

    #[test]
    fn endpoint_precedence_and_token_redaction() {
        let ep = resolve_endpoint_with(
            Some("https://edge.ts.net:7420/"),
            Some("cli-secret"),
            Some("100.64.0.2:7421"),
            None,
            Some("https://env.ts.net:7420"),
            Some("env-secret"),
            Some("100.64.0.9:7421"),
            Some("/tmp/axon.sock"),
            |_| unreachable!("remote CLI --url must not load local config"),
        )
        .unwrap();
        assert_eq!(
            ep,
            Endpoint::Remote {
                base_url: "https://edge.ts.net:7420".into(),
                token: Some("cli-secret".into()),
                quic_addr: Some("100.64.0.2:7421".into()),
            }
        );
        let dbg = format!("{ep:?}");
        assert!(!dbg.contains("cli-secret"), "{dbg}");
        assert!(dbg.contains("has_token: true"), "{dbg}");

        // Ambient AXON_URL is overridden by explicit AXON_SOCK or --config.
        let local = resolve_endpoint_with(
            None,
            None,
            None,
            None,
            Some("https://env.ts.net:7420"),
            Some("env-secret"),
            None,
            Some("/tmp/override.sock"),
            |_| unreachable!(),
        )
        .unwrap();
        assert_eq!(
            local,
            Endpoint::Local {
                socket: "/tmp/override.sock".into(),
                fallback_token: None,
            }
        );

        // Ambient AXON_URL + AXON_TOKEN works when no local socket override is set.
        let env_remote = resolve_endpoint_with(
            None,
            None,
            None,
            None,
            Some("https://env.ts.net:7420"),
            Some("env-secret"),
            None,
            None,
            |_| unreachable!(),
        )
        .unwrap();
        assert_eq!(
            env_remote,
            Endpoint::Remote {
                base_url: "https://env.ts.net:7420".into(),
                token: Some("env-secret".into()),
                quic_addr: None,
            }
        );

        // Invalid URLs fail closed.
        for bad in [
            "ftp://example.com",
            "https://user:pass@example.com",
            "https://example.com?token=abc",
            "https://example.com#frag",
        ] {
            assert!(validate_remote_url(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn shell_join_quotes_safely_and_rejects_empty_or_nul() {
        assert_eq!(
            shell_join_exec(&["agy".into(), "--prompt".into(), "it's ok".into()]).unwrap(),
            "exec 'agy' '--prompt' 'it'\\''s ok'"
        );
        assert!(shell_join_exec(&[]).is_err());
        assert!(shell_join_exec(&["a\0b".into()]).is_err());
    }

    #[test]
    fn remote_create_plans_new_vs_existing_and_rejects_ambiguous_session() {
        let mut topo = TopologyResponse::default();
        topo.sessions.push(SessionSummary {
            host_id: "ffl".into(),
            session_id: "s-1".into(),
            name: "demo".into(),
            window_count: 1,
        });
        let reuse = plan_remote_create(
            &topo,
            "ffl",
            Some(" demo "),
            Some(" hi ".into()),
            Some("exec 'agy'".into()),
            Some("~/proj".into()),
            Some("mini:p-lead".parse().unwrap()),
        )
        .unwrap();
        assert_eq!(reuse.sub_path, "/machines/ffl/sessions/s-1/windows");
        assert_eq!(
            reuse.body,
            json!({"name":"hi","command":"exec 'agy'","cwd":"~/proj","parentPaneKey":"mini:p-lead"})
        );

        let fresh = plan_remote_create(
            &topo,
            "ffl",
            Some(" 新 项目 "),
            Some("　前端.v2　".into()),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(fresh.sub_path, "/machines/ffl/sessions");
        assert_eq!(fresh.body, json!({"name":"新 项目","windowName":"前端.v2"}));

        topo.sessions.push(SessionSummary {
            host_id: "ffl".into(),
            session_id: "s-2".into(),
            name: "demo".into(),
            window_count: 2,
        });
        let err = plan_remote_create(&topo, "ffl", Some("demo"), None, None, None, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("s-1") && err.contains("s-2"), "{err}");
    }

    #[test]
    fn remote_create_prefers_exact_id_then_active_then_empty_session() {
        let mut topo = TopologyResponse::default();
        let session = |id: &str, name: &str, window_count| SessionSummary {
            host_id: "ffl".into(),
            session_id: id.into(),
            name: name.into(),
            window_count,
        };
        let plan = |topo: &TopologyResponse, name| {
            plan_remote_create(topo, "ffl", Some(name), None, None, None, None)
        };
        topo.sessions.push(session("old", "demo", 0));
        assert_eq!(
            plan(&topo, "demo").unwrap().sub_path,
            "/machines/ffl/sessions/old/windows"
        );
        topo.sessions.push(session("other", "demo", 0));
        assert!(
            plan(&topo, "demo")
                .unwrap_err()
                .to_string()
                .contains("ambiguous session")
        );

        topo.sessions.push(session("active", "demo", 1));
        assert_eq!(
            plan(&topo, " demo ").unwrap().sub_path,
            "/machines/ffl/sessions/active/windows"
        );
        topo.sessions.push(session("demo", "renamed", 0));
        assert_eq!(
            plan(&topo, " demo ").unwrap().sub_path,
            "/machines/ffl/sessions/demo/windows"
        );
        // The ID of one that went with its last window.
        let old = "287eefa6-0000-4000-8000-000000000000";
        assert_eq!(
            plan(&topo, old).unwrap().sub_path,
            format!("/machines/ffl/sessions/{old}/windows")
        );
        // A checksum is a name like any other.
        let sum = "d41d8cd98f00b204e9800998ecf8427e";
        let plan = plan(&topo, sum).unwrap();
        assert_eq!(plan.sub_path, "/machines/ffl/sessions");
    }

    #[test]
    fn remote_create_rejects_blank_and_control_characters_before_trimming() {
        let topo = TopologyResponse::default();
        for raw in ["", " 　", "\tdev", "dev\n", "de\0v"] {
            let err =
                plan_remote_create(&topo, "ffl", Some(raw), None, None, None, None).unwrap_err();
            assert_eq!(err.to_string(), "invalid --session", "{raw:?}");
            let err = plan_remote_create(&topo, "ffl", None, Some(raw.into()), None, None, None)
                .unwrap_err();
            assert_eq!(err.to_string(), "invalid --window", "{raw:?}");
        }
    }

    #[test]
    fn resolve_parent_from_env_prefers_key_then_id() {
        assert_eq!(
            resolve_parent_from_env("ffl", Some("mini:p-1"), Some("p-2")),
            Some("mini:p-1".parse().unwrap())
        );
        assert_eq!(
            resolve_parent_from_env("ffl", Some(""), Some("p-2")),
            Some("ffl:p-2".parse().unwrap())
        );
        assert_eq!(
            resolve_parent_from_env("ffl", Some("not valid key"), Some("p-3")),
            Some("ffl:p-3".parse().unwrap())
        );
        assert_eq!(resolve_parent_from_env("ffl", None, None), None);
    }

    #[test]
    fn axonsock_lazy_fallback_token_matches_only_configured_socket() {
        let matched = fallback_token_for_socket_with("/tmp/real.sock", || {
            Ok(("/tmp/real.sock".into(), Some("local-secret".into())))
        });
        assert_eq!(matched.as_deref(), Some("local-secret"));

        let mismatched = fallback_token_for_socket_with("/tmp/other.sock", || {
            Ok(("/tmp/real.sock".into(), Some("local-secret".into())))
        });
        assert_eq!(mismatched, None);

        let empty = fallback_token_for_socket_with("/tmp/real.sock", || {
            Ok(("/tmp/real.sock".into(), Some(String::new())))
        });
        assert_eq!(empty, None);

        let missing = fallback_token_for_socket_with("/tmp/real.sock", || bail!("missing config"));
        assert_eq!(missing, None);
    }

    #[test]
    fn shells_name_the_missing_command() {
        for (said, name) in [
            ("/bin/sh: line 1: claude: command not found", Some("claude")),
            ("hi\n/bin/sh: 1: claude: not found\n", Some("claude")),
            ("zsh:1: command not found: claude", Some("claude")),
            ("/bin/sh: line 1: ./claude: No such file or directory", None),
            ("/bin/sh: 1: ./claude: not found", None),
            ("404 not found", None),
        ] {
            assert_eq!(super::missing_command(said), name, "{said}");
        }
    }
}
