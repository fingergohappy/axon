//! `axon template` and `axon start`: a command and a first prompt, by name.
use std::collections::BTreeMap;

use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::PaneKey,
    template::{StartTemplateRequest, Template, TemplateInput, TemplatePlace, TemplatesResponse},
    topology::TopologyResponse,
};
use clap::{Args, Subcommand};
use reqwest::Method;
use serde_json::{Value, json};

use crate::client::{ApiClient, target_host};

#[derive(Subcommand)]
pub(crate) enum Action {
    /// List the templates of a host.
    List {
        /// Host node ID (defaults to the connected daemon).
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Add a template to a host.
    Add {
        name: String,
        /// Command as typed in your shell. Aliases work with zsh and bash.
        #[arg(long)]
        cmd: String,
        /// First prompt, passed as the last argument. {name} is a parameter.
        #[arg(long, default_value = "")]
        prompt: String,
        /// Always open in this session (ID or name) and --cwd, instead of where you are.
        #[arg(long, requires = "cwd")]
        session: Option<String>,
        #[arg(long, requires = "session")]
        cwd: Option<String>,
        #[arg(long)]
        host: Option<String>,
    },
    /// Change some fields of a template.
    Edit {
        name: String,
        /// New name.
        #[arg(long)]
        rename: Option<String>,
        #[arg(long)]
        cmd: Option<String>,
        #[arg(long)]
        prompt: Option<String>,
        /// Either of the two is enough if the template has a fixed place.
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        cwd: Option<String>,
        /// Open where you are again.
        #[arg(long, conflicts_with_all = ["session", "cwd"])]
        follow: bool,
        #[arg(long)]
        host: Option<String>,
    },
    /// Remove a template. Windows that it has started stay.
    Rm {
        name: String,
        #[arg(long)]
        host: Option<String>,
    },
}

#[derive(Args)]
pub(crate) struct Start {
    template: String,
    /// Parameters, in the order of the prompt or as name=value.
    params: Vec<String>,
    /// Host node ID (defaults to the connected daemon).
    #[arg(long)]
    host: Option<String>,
    /// Session (ID or name) for the new window. Defaults to that of the current pane.
    #[arg(long)]
    session: Option<String>,
    /// Defaults to the fixed directory of the template, or else the current one. On
    /// another host, a template without a fixed place needs it.
    #[arg(long)]
    cwd: Option<String>,
}

async fn list(api: &ApiClient, host: &str) -> Result<Vec<Template>> {
    let path = format!("/machines/{host}/templates");
    let reply = api.control_request(Method::GET, &path, Value::Null).await?;
    Ok(serde_json::from_value::<TemplatesResponse>(reply)?.templates)
}

async fn find(api: &ApiClient, host: &str, name: &str) -> Result<Template> {
    let templates = list(api, host).await?;
    ensure!(!templates.is_empty(), "no templates on {host}");
    let names: Vec<_> = templates.iter().map(|t| t.name.clone()).collect();
    templates
        .into_iter()
        .find(|t| t.name == name)
        .with_context(|| {
            format!(
                "no template \"{name}\" on {host}, only: {}",
                names.join(", ")
            )
        })
}

fn session_id(topo: &TopologyResponse, host: &str, wanted: &str) -> Result<(String, String)> {
    // "local" only groups surfaces of other programs. No window opens there.
    let on_host = || {
        topo.sessions
            .iter()
            .filter(|s| s.host_id == host && s.session_id != "local")
    };
    let mut found: Vec<_> = match on_host().find(|s| s.session_id == wanted) {
        Some(session) => vec![session],
        None => on_host().filter(|s| s.name == wanted).collect(),
    };
    if found.iter().any(|s| s.window_count > 0) {
        found.retain(|s| s.window_count > 0);
    }
    match found[..] {
        [session] => Ok((session.session_id.clone(), session.name.clone())),
        [] => bail!("no session \"{wanted}\" on {host}"),
        _ => bail!(
            "several sessions on {host} are named \"{wanted}\", use the ID: {}",
            found
                .iter()
                .map(|s| s.session_id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// The host that opens the window expands its own `~`. Other paths can be
/// relative only where that host is this one.
fn directory(cwd: String, is_here: bool) -> Result<String> {
    if is_here && !cwd.starts_with('~') {
        axon_mesh::expand(&cwd)
    } else {
        Ok(cwd)
    }
}

async fn place(
    api: &ApiClient,
    host: &str,
    session: Option<String>,
    cwd: Option<String>,
    old: Option<TemplatePlace>,
    is_here: bool,
) -> Result<Option<TemplatePlace>> {
    if session.is_none() && cwd.is_none() {
        return Ok(old);
    }
    let (old_session, old_cwd) = old.map(|p| ((p.session_id, p.session_name), p.cwd)).unzip();
    let session = match session {
        Some(name) => Some(session_id(&api.topology().await?, host, &name)?),
        None => old_session,
    };
    let cwd = cwd.map(|cwd| directory(cwd, is_here)).transpose()?;
    let ((session_id, session_name), cwd) = session
        .zip(cwd.or(old_cwd))
        .context("a fixed place needs both --session and --cwd")?;
    Ok(Some(TemplatePlace {
        session_id,
        session_name,
        cwd,
    }))
}

fn row(t: &Template) -> String {
    let mut line = format!("{}  {}", t.name, t.command);
    if !t.prompt.is_empty() {
        line += &format!("  {}", axon_providers::clip_line(&t.prompt, 60));
    }
    if let Some(place) = &t.place {
        line += &format!("  [{} · {}]", place.session_name, place.cwd);
    }
    line
}

impl Action {
    pub(crate) async fn run(self, api: &ApiClient, node: &str) -> Result<()> {
        match self {
            Self::List { host, json } => {
                let templates = list(api, &target_host(node, host.as_deref())?).await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&templates)?);
                } else if templates.is_empty() {
                    println!("No templates.");
                } else {
                    for t in &templates {
                        println!("{}", row(t));
                    }
                }
            }
            Self::Add {
                name,
                cmd,
                prompt,
                session,
                cwd,
                host,
            } => {
                let host = target_host(node, host.as_deref())?;
                let is_here = host == node && !api.is_remote();
                let input = TemplateInput {
                    name,
                    command: cmd,
                    prompt,
                    place: place(api, &host, session, cwd, None, is_here).await?,
                };
                let path = format!("/machines/{host}/templates");
                save(api, Method::POST, &path, &input).await?;
            }
            Self::Edit {
                name,
                rename,
                cmd,
                prompt,
                session,
                cwd,
                follow,
                host,
            } => {
                let host = target_host(node, host.as_deref())?;
                let old = find(api, &host, &name).await?;
                let is_here = host == node && !api.is_remote();
                let old_place = old.place.filter(|_| !follow);
                let input = TemplateInput {
                    name: rename.unwrap_or(old.name),
                    command: cmd.unwrap_or(old.command),
                    prompt: prompt.unwrap_or(old.prompt),
                    place: place(api, &host, session, cwd, old_place, is_here).await?,
                };
                let path = format!("/machines/{host}/templates/{}", old.id);
                save(api, Method::PUT, &path, &input).await?;
            }
            Self::Rm { name, host } => {
                let host = target_host(node, host.as_deref())?;
                let id = find(api, &host, &name).await?.id;
                let path = format!("/machines/{host}/templates/{id}");
                api.control_request(Method::DELETE, &path, Value::Null)
                    .await?;
            }
        }
        Ok(())
    }
}

async fn save(api: &ApiClient, method: Method, path: &str, input: &TemplateInput) -> Result<()> {
    let saved = api.control_request(method, path, json!(input)).await?;
    println!("{}", row(&serde_json::from_value(saved)?));
    Ok(())
}

impl Start {
    pub(crate) async fn run(
        self,
        api: &ApiClient,
        node: &str,
        sender: Option<PaneKey>,
    ) -> Result<()> {
        let host = target_host(node, self.host.as_deref())?;
        let template = find(api, &host, &self.template).await?;
        let params = values(&template.params, &self.params)?;
        let is_here = host == node && !api.is_remote();
        let mut request = StartTemplateRequest {
            params,
            cwd: self.cwd.map(|cwd| directory(cwd, is_here)).transpose()?,
            parent_pane_key: sender.clone(),
            ..Default::default()
        };
        if self.session.is_some() || template.place.is_none() {
            let topo = api.topology().await?;
            let here = || {
                let pane = topo
                    .panes
                    .iter()
                    .find(|p| Some(&p.key) == sender.as_ref())?;
                let window = topo
                    .windows
                    .iter()
                    .find(|w| w.window_id == pane.window_id)?;
                (window.host_id == host).then(|| window.session_id.clone())
            };
            request.session_id = Some(match self.session {
                Some(session) => session_id(&topo, &host, &session)?.0,
                None => here().context("choose the session with --session")?,
            });
            if request.cwd.is_none() && template.place.is_none() {
                ensure!(is_here, "choose the directory on {host} with --cwd");
                let cwd = std::env::current_dir()?;
                request.cwd = Some(cwd.to_str().context("invalid cwd")?.into());
            }
        }
        let path = format!("/machines/{host}/templates/{}/start", template.id);
        let started = api
            .control_request(Method::POST, &path, json!(request))
            .await?;
        println!("{}", crate::field(&started, "paneKey"));
        Ok(())
    }
}

fn values(names: &[String], given: &[String]) -> Result<BTreeMap<String, String>> {
    let mut values = BTreeMap::new();
    let mut rest = Vec::new();
    for arg in given {
        match arg.split_once('=') {
            Some((name, value)) if names.iter().any(|n| n == name) => {
                ensure!(
                    values.insert(name.to_owned(), value.to_owned()).is_none(),
                    "\"{name}\" is given twice"
                );
            }
            _ => rest.push(arg.clone()),
        }
    }
    let open: Vec<_> = names.iter().filter(|n| !values.contains_key(*n)).collect();
    ensure!(
        open.len() == rest.len(),
        "this template takes {} parameters{}{}",
        names.len(),
        if names.is_empty() { "" } else { ": " },
        names.join(", ")
    );
    values.extend(open.into_iter().cloned().zip(rest));
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::values;

    #[test]
    fn parameters_go_by_position_or_by_name() {
        let names = ["pr".to_owned(), "base".to_owned()];
        let get = |args: &[&str]| {
            values(
                &names,
                &args.iter().map(|a| (*a).to_owned()).collect::<Vec<_>>(),
            )
            .map(|v| (v["pr"].clone(), v["base"].clone()))
        };
        let want = ("480".to_owned(), "main".to_owned());
        assert_eq!(get(&["480", "main"]).unwrap(), want);
        assert_eq!(get(&["base=main", "480"]).unwrap(), want);
        assert_eq!(get(&["x=1", "main"]).unwrap().0, "x=1");
        for bad in [&["480"][..], &["1", "2", "3"], &["pr=1", "pr=2", "x"]] {
            assert!(get(bad).is_err(), "{bad:?}");
        }
    }
}
