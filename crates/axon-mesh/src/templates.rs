//! Templates of a host: list, edit and start them.
use anyhow::Result;
use axon_dispatch::TemplateService;
use axon_proto::{
    address::validate_id,
    template::{StartTemplateRequest, Template, TemplateInput, TemplatesResponse},
};
use axum::{
    Extension, Json,
    extract::{Path, State},
};
use http::Method;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::{
    Api, Mesh,
    auth::Sender,
    headless::{Caller, explain_peer},
    panes::{Create, Destination},
};

type Peer = Option<Extension<Sender>>;

/// The templates are in the database of the host that runs them.
async fn forward<T: DeserializeOwned>(
    m: &Mesh,
    host: &str,
    method: Method,
    path: &str,
    body: Option<&impl Serialize>,
) -> Result<T> {
    let body = body.map(serde_json::to_vec).transpose()?;
    m.rpc(
        host,
        method,
        &format!("/peer/v1/machines/{host}/templates{path}"),
        body.unwrap_or_default(),
    )
    .await
    .map_err(|error| explain_peer(host, "templates", error))
}

pub(crate) async fn list(
    State(m): State<Mesh>,
    peer: Peer,
    Path(host): Path<String>,
) -> Api<TemplatesResponse> {
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            forward(&m, &host, Method::GET, "", None::<&()>).await?,
        ));
    }
    let templates = m
        .db(|m| Ok(TemplateService::new(m.store.clone()).list()?))
        .await?;
    Ok(Json(TemplatesResponse { templates }))
}

pub(crate) async fn create(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    Path(host): Path<String>,
    Json(input): Json<TemplateInput>,
) -> Api<Template> {
    m.refuse_worker(caller, None).await?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            forward(&m, &host, Method::POST, "", Some(&input)).await?,
        ));
    }
    Ok(Json(
        m.db(move |m| Ok(TemplateService::new(m.store.clone()).create(input)?))
            .await?,
    ))
}

pub(crate) async fn replace(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    Path((host, id)): Path<(String, String)>,
    Json(input): Json<TemplateInput>,
) -> Api<Template> {
    m.refuse_worker(caller, None).await?;
    validate_id(&id)?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            forward(&m, &host, Method::PUT, &format!("/{id}"), Some(&input)).await?,
        ));
    }
    Ok(Json(
        m.db(move |m| Ok(TemplateService::new(m.store.clone()).replace(&id, input)?))
            .await?,
    ))
}

pub(crate) async fn remove(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    Path((host, id)): Path<(String, String)>,
) -> Api<Value> {
    m.refuse_worker(caller, None).await?;
    validate_id(&id)?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            forward(&m, &host, Method::DELETE, &format!("/{id}"), None::<&()>).await?,
        ));
    }
    Ok(Json(
        m.db(move |m| {
            TemplateService::new(m.store.clone()).delete(&id)?;
            Ok(json!({"id": id, "removed": true}))
        })
        .await?,
    ))
}

pub(crate) async fn start(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    Path((host, id)): Path<(String, String)>,
    Json(req): Json<StartTemplateRequest>,
) -> Api<Value> {
    m.refuse_worker(caller, req.parent_pane_key.as_ref())
        .await?;
    validate_id(&id)?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            forward(&m, &host, Method::POST, &format!("/{id}/start"), Some(&req)).await?,
        ));
    }
    let template = m
        .db(move |m| Ok(TemplateService::new(m.store.clone()).get(&id)?))
        .await?;
    let prompt = template
        .render(&req.params)
        .map_err(|text| anyhow::anyhow!(text))?;
    let window = template.window_name(&req.params);
    let place = template.place;
    let destination = match (req.session_id, &place) {
        (Some(id), _) => {
            validate_id(&id)?;
            Destination::Window(id)
        }
        (None, Some(place)) => Destination::Remembered {
            id: place.session_id.clone(),
            name: place.session_name.clone(),
        },
        (None, None) => {
            return Err(anyhow::anyhow!("this template needs a session to open in").into());
        }
    };
    if let Some(cwd) = &req.cwd {
        // Anything else would be relative to the directory of the daemon.
        axon_dispatch::templates::check_directory(cwd)?;
    }
    let cwd = req
        .cwd
        .or(place.map(|place| place.cwd))
        .unwrap_or_else(|| "~".into());
    let shell = std::env::var("SHELL").unwrap_or_default();
    let (argv, env) = launch(&shell, &template.command, &prompt);
    let create = Create::started(window.clone(), argv, env, cwd, req.parent_pane_key);
    let mut started = tokio::spawn(async move { m.spawn(create, destination).await }).await??;
    // For clients that show the window before the event about it arrives.
    started["windowName"] = json!(window);
    Ok(Json(started))
}

const PROMPT_ENV: &str = "AXON_TEMPLATE_PROMPT";

pub(crate) fn runner(shell: &str) -> (&str, &'static str) {
    match shell.rsplit('/').next() {
        Some("zsh" | "bash") => (shell, "-ic"),
        _ => ("/bin/sh", "-c"),
    }
}

/// Runs the command in the user's interactive shell, which is the one that
/// knows aliases such as `clt`. Only zsh and bash do so, others get `/bin/sh`.
/// The prompt becomes an argument of its own, so nothing in it is ever run or
/// expanded. It comes by the environment, as the startup files of the shell
/// see the arguments, and could change them. If the command cannot be run, the
/// window stays open as a shell that shows the message.
pub(crate) fn launch(
    shell: &str,
    command: &str,
    prompt: &str,
) -> (Vec<String>, BTreeMap<String, String>) {
    let (runner, flags) = runner(shell);
    let (before, arguments) = if prompt.is_empty() {
        (String::new(), "")
    } else {
        (
            format!("set -- \"${PROMPT_ENV}\"; unset {PROMPT_ENV}; "),
            r#" "$@""#,
        )
    };
    let script = format!(
        r#"{before}{command}{arguments} || {{ code=$?; case $code in 126|127) exec "$0" -i;; esac; exit $code; }}"#
    );
    let shell = if shell.is_empty() { runner } else { shell };
    let argv = vec![runner.into(), flags.into(), script, shell.into()];
    let env = (!prompt.is_empty()).then(|| (PROMPT_ENV.to_owned(), prompt.to_owned()));
    (argv, env.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::launch;
    use std::process::{Command, Stdio};

    fn run_in(shell: &str, home: &str, command: &str, prompt: &str) -> (Option<i32>, String) {
        let (argv, env) = launch(shell, command, prompt);
        let out = Command::new(&argv[0])
            .args(&argv[1..])
            .envs(env)
            .env("HOME", home)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        (out.status.code(), String::from_utf8(out.stdout).unwrap())
    }

    fn run(command: &str, prompt: &str) -> (Option<i32>, String) {
        run_in("/bin/sh", "/", command, prompt)
    }

    #[test]
    fn the_prompt_is_one_argument_and_never_run() {
        let prompt = "it's \"$HOME\" `id` $(id); exit 3\n*";
        assert_eq!(
            run("printf '[%s]'", prompt),
            (Some(0), format!("[{prompt}]"))
        );
        assert_eq!(run("printf '%s' A=1", ""), (Some(0), "A=1".into()));
        let left = "sh -c 'printf %s \"${AXON_TEMPLATE_PROMPT-gone}\"'";
        assert_eq!(run(left, "x"), (Some(0), "gone".into()));
    }

    #[test]
    fn startup_files_give_aliases_but_do_not_see_the_prompt() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join(".bashrc"),
            "alias show='printf \"[%s]\"'\nprintf \"$#\"\nset -- changed\n",
        )
        .unwrap();
        let home = home.path().to_str().unwrap();
        assert_eq!(
            run_in("/bin/bash", home, "show", "a b"),
            (Some(0), "0[a b]".into())
        );
    }

    #[test]
    fn the_exit_code_is_kept_unless_the_command_cannot_be_run() {
        assert_eq!(run("sh -c 'exit 3'", ""), (Some(3), String::new()));
        assert_eq!(run("false", "x").0, Some(1));
        // The shell that follows ends at once, for want of input.
        assert_eq!(run("no-such-command-here", "x").0, Some(0));
        assert_eq!(run("/", "x").0, Some(0));
    }

    #[test]
    fn aliases_need_the_shell_of_the_user() {
        let argv = |shell| launch(shell, "clt", "hi").0;
        assert_eq!(argv("/usr/bin/zsh")[..2], ["/usr/bin/zsh", "-ic"]);
        assert_eq!(argv("/usr/bin/fish")[..2], ["/bin/sh", "-c"]);
        assert_eq!(argv("/usr/bin/fish")[3], "/usr/bin/fish");
        assert_eq!(argv("")[..2], ["/bin/sh", "-c"]);
        assert_eq!(argv("")[3], "/bin/sh");
        assert!(launch("", "clt", "").1.is_empty());
    }
}
