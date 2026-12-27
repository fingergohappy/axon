//! `axon mac`: the desktop of a Mac, for agents. The Nekox app on that Mac does
//! the work and decides what is allowed.
use std::{
    fmt::Write as _,
    io::{Read, Write as _},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
};

use anyhow::{Context, Result, anyhow, bail};
use axon_proto::v2::{InvokeError, InvokeOutcome, InvokeRequest};
use base64::{Engine, prelude::BASE64_STANDARD};
use clap::{Args, Subcommand};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{
    client::{ApiClient, target_host},
    search::plain,
};

/// Longer values are cut in the text of a tree. `--json` has all of it.
const MAX_TEXT: usize = 200;

#[derive(Args)]
pub(crate) struct Mac {
    /// The Mac (defaults to this machine).
    #[arg(long, global = true, value_parser = |raw: &str| target_host("", Some(raw)))]
    host: Option<String>,
    /// Give up and cancel after this many seconds. The user may have to allow the action first.
    #[arg(
        long, global = true, value_name = "SECONDS", default_value_t = 90,
        value_parser = clap::value_parser!(u64).range(1..=300)
    )]
    timeout: u64,
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Whether desktop control is on, what macOS allows, and the app in front.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// List the open windows.
    Windows {
        #[arg(long)]
        json: bool,
    },
    /// Save a picture of the front window, another window or a display, and print its path.
    Shot {
        /// Window ID from `axon mac windows`.
        #[arg(long, conflicts_with = "display")]
        window: Option<i64>,
        #[arg(long)]
        display: Option<i64>,
        /// File to write (defaults to a new one in the temporary directory).
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
    /// Print the elements of the front window or another one, with their IDs.
    Tree {
        /// Window ID from `axon mac windows`.
        #[arg(long)]
        window: Option<i64>,
        /// Levels to descend.
        #[arg(long)]
        depth: Option<u32>,
        #[arg(long)]
        json: bool,
    },
    /// Press an element of a tree.
    Press {
        /// Element ID from `axon mac tree`.
        id: String,
        /// Snapshot ID, the first line of that tree.
        #[arg(long)]
        snapshot: String,
        /// Another action that the tree lists for the element.
        #[arg(long)]
        action: Option<String>,
    },
    /// Replace the text of an element of a tree.
    Set {
        /// Element ID from `axon mac tree`.
        id: String,
        #[arg(allow_hyphen_values = true)]
        text: String,
        /// Snapshot ID, the first line of that tree.
        #[arg(long)]
        snapshot: String,
    },
    /// Click at a point of the screen, in points from the top left.
    Click {
        #[arg(allow_negative_numbers = true)]
        x: f64,
        #[arg(allow_negative_numbers = true)]
        y: f64,
        #[arg(long, value_parser = ["left", "right", "middle"])]
        button: Option<String>,
        /// 2 for a double click.
        #[arg(long, value_parser = clap::value_parser!(u8).range(1..=3))]
        count: Option<u8>,
    },
    /// Scroll at a point of the screen.
    #[command(group(clap::ArgGroup::new("distance").args(["dx", "dy"]).required(true).multiple(true)))]
    Scroll {
        #[arg(allow_negative_numbers = true)]
        x: f64,
        #[arg(allow_negative_numbers = true)]
        y: f64,
        #[arg(long, default_value_t = 0.0, allow_negative_numbers = true)]
        dx: f64,
        #[arg(long, default_value_t = 0.0, allow_negative_numbers = true)]
        dy: f64,
    },
    /// Type text where the keyboard focus is.
    Type {
        #[arg(allow_hyphen_values = true)]
        text: String,
    },
    /// Press a key or a combination, such as `return` or `cmd+shift+p`.
    Key { keys: String },
    /// Open an app or a URL.
    #[command(group(clap::ArgGroup::new("what").args(["app", "address"]).required(true)))]
    Open {
        /// An address such as https://example.com.
        // Not `--url`, which is the daemon to talk to.
        #[arg(value_name = "URL")]
        address: Option<String>,
        #[arg(long)]
        app: Option<String>,
    },
    /// Run a shortcut of the Shortcuts app and print its output.
    Shortcut {
        name: String,
        #[arg(long, allow_hyphen_values = true)]
        input: Option<String>,
    },
    /// Run AppleScript and print its output.
    Script {
        /// The source, or `-` to read it from stdin.
        source: String,
    },
}

impl Action {
    /// The name and the parameters on the wire. What is not given is left out.
    fn call(&self) -> Result<(&'static str, Map<String, Value>)> {
        let (action, params) = match self {
            Self::Status { .. } => ("status", json!({})),
            Self::Windows { .. } => ("windows", json!({})),
            Self::Shot {
                window, display, ..
            } => (
                "screenshot",
                json!({"windowId": window, "display": display}),
            ),
            Self::Tree { window, depth, .. } => {
                ("tree", json!({"windowId": window, "depth": depth}))
            }
            Self::Press {
                id,
                snapshot,
                action,
            } => (
                "press",
                json!({"snapshot": snapshot, "id": id, "action": action}),
            ),
            Self::Set { id, text, snapshot } => {
                ("set", json!({"snapshot": snapshot, "id": id, "text": text}))
            }
            Self::Click {
                x,
                y,
                button,
                count,
            } => (
                "click",
                json!({"x": x, "y": y, "button": button, "count": count}),
            ),
            Self::Scroll { x, y, dx, dy } => {
                ("scroll", json!({"x": x, "y": y, "dx": dx, "dy": dy}))
            }
            Self::Type { text } => ("type", json!({"text": text})),
            Self::Key { keys } => ("key", json!({"keys": keys})),
            Self::Open { address, app } => ("open", json!({"app": app, "url": address})),
            Self::Shortcut { name, input } => ("shortcut", json!({"name": name, "input": input})),
            Self::Script { source } if source == "-" => {
                let mut source = String::new();
                std::io::stdin()
                    .read_to_string(&mut source)
                    .context("cannot read the script from stdin")?;
                ("script", json!({"source": source}))
            }
            Self::Script { source } => ("script", json!({"source": source})),
        };
        let Value::Object(mut params) = params else {
            unreachable!("every action has an object");
        };
        params.retain(|_, value| !value.is_null());
        Ok((action, params))
    }

    fn print(&self, value: &Value) -> Result<()> {
        match self {
            Self::Status { json: true }
            | Self::Windows { json: true }
            | Self::Tree { json: true, .. } => println!("{value}"),
            Self::Status { .. } => print!("{}", status(value)),
            Self::Windows { .. } => print!("{}", windows(value)?),
            Self::Tree { .. } => print!("{}", tree(value)?),
            Self::Shot { output, .. } => {
                let path = save(value, output.clone())?;
                println!("{}", path.display());
                eprintln!(
                    "{}x{} pixels, {} per point",
                    value["width"], value["height"], value["scale"]
                );
            }
            Self::Shortcut { .. } | Self::Script { .. } => match &value["output"] {
                Value::Null => {}
                Value::String(text) => println!("{}", text.trim_end_matches('\n')),
                other => println!("{other}"),
            },
            _ => println!("ok"),
        }
        Ok(())
    }
}

impl Mac {
    pub(crate) async fn run(self, api: &ApiClient) -> Result<()> {
        let (action, params) = self.action.call()?;
        let request = InvokeRequest {
            host: self.host,
            capability: "desktop".into(),
            action: action.into(),
            params,
            timeout_ms: self.timeout * 1000,
        };
        match api.invoke(&request).await? {
            InvokeOutcome::Value(value) => self.action.print(&value),
            InvokeOutcome::Error(error) => Err(explain(
                &error,
                request.host.as_deref().unwrap_or("this Mac"),
            )),
        }
    }
}

/// What the agent should do now.
fn explain(error: &InvokeError, host: &str) -> anyhow::Error {
    let advice = match error.code.as_str() {
        "disabled" => format!(
            "desktop control is off on {host}. Ask the user to turn it on in the settings of Nekox"
        ),
        "denied" => {
            "the user or a rule of Nekox refused this. Stop and tell the user, do not try another way"
                .into()
        }
        "not_confirmed" => format!(
            "nobody allowed this on {host} in time. Tell the user, and try again only when they are there"
        ),
        "permission" => format!(
            "macOS on {host} does not let Nekox do this. Ask the user to allow it in System Settings > Privacy & Security"
        ),
        "not_found" => "there is no such window, element, app or shortcut. Look again with `axon mac windows` or `axon mac tree`".into(),
        "stale" => "the window has changed since that tree. Run `axon mac tree` again and use its new IDs".into(),
        "busy" => "another action is still running. Try again in a moment".into(),
        "cancelled" => "the action was cancelled on the Mac. Stop and ask the user before you go on".into(),
        "invalid" => "Nekox does not accept these parameters. Correct them, see `axon mac help`".into(),
        "failed" => "the action did not work. Look at the screen before you try again".into(),
        "unavailable" => format!(
            "no Nekox to do this on {host}. Ask the user to start Nekox there, or name the Mac with --host"
        ),
        "unknown" => "nobody knows whether this was done. Look at the screen before you repeat it".into(),
        _ => "the action was not done".into(),
    };
    let mut text = format!("{}: {advice}", plain(&error.code));
    if !error.message.is_empty() {
        let _ = write!(text, " ({})", plain(&error.message));
    }
    anyhow!(text)
}

/// Text or a number as it is, without quotes and control characters.
fn word(value: &Value) -> String {
    match value {
        Value::String(text) => plain(text),
        Value::Null => "-".into(),
        other => other.to_string(),
    }
}

fn quoted(value: &Value) -> String {
    let text = word(value);
    let mut short: String = text.chars().take(MAX_TEXT).collect();
    if short.len() < text.len() {
        short.push('…');
    }
    format!("\"{short}\"")
}

/// `[x,y widthxheight]`, or nothing if the element has no place.
fn frame(value: &Value) -> String {
    let side = |key: &str| value[key].as_f64().map(f64::round);
    match (side("x"), side("y"), side("width"), side("height")) {
        (Some(x), Some(y), Some(width), Some(height)) => format!(" [{x},{y} {width}x{height}]"),
        _ => String::new(),
    }
}

fn status(value: &Value) -> String {
    let choose = |value: &Value, yes: &'static str, no: &'static str| match value.as_bool() {
        Some(true) => yes,
        Some(false) => no,
        None => "unknown",
    };
    let permissions = &value["permissions"];
    let front = match &value["frontApp"] {
        Value::Object(app) => word(app.get("name").or(app.get("app")).unwrap_or(&Value::Null)),
        app => word(app),
    };
    format!(
        "desktop control: {}\nscreen recording: {}\naccessibility: {}\nscreen: {}\nfront app: {front}\n",
        choose(&value["enabled"], "on", "off"),
        choose(&permissions["screen"], "allowed", "not allowed"),
        choose(&permissions["accessibility"], "allowed", "not allowed"),
        choose(&value["isLocked"], "locked", "unlocked"),
    )
}

fn windows(value: &Value) -> Result<String> {
    let rows = value.as_array().context("unexpected answer from Nekox")?;
    if rows.is_empty() {
        return Ok("No windows.\n".into());
    }
    let mut out = String::new();
    for row in rows {
        let _ = write!(
            out,
            "{}  {}  {}{}",
            word(&row["windowId"]),
            word(&row["app"]),
            quoted(&row["title"]),
            frame(&row["frame"])
        );
        out += if row["isFront"] == true {
            "  front\n"
        } else {
            "\n"
        };
    }
    Ok(out)
}

fn tree(value: &Value) -> Result<String> {
    let root = value.get("root").filter(|root| root.is_object());
    let root = root.context("unexpected answer from Nekox")?;
    let mut out = format!("snapshot {}\n", word(&value["snapshot"]));
    let mut open = vec![(0, root)];
    while let Some((depth, node)) = open.pop() {
        let _ = write!(
            out,
            "{:indent$}{} {}",
            "",
            word(&node["id"]),
            word(&node["role"]),
            indent = depth * 2
        );
        if node["title"]
            .as_str()
            .is_some_and(|title| !title.is_empty())
        {
            let _ = write!(out, " {}", quoted(&node["title"]));
        }
        if node["isSecure"] == true {
            out += " = (password)";
        } else if !matches!(&node["value"], Value::Null) && node["value"] != "" {
            let _ = write!(out, " = {}", quoted(&node["value"]));
        }
        out += &frame(&node["frame"]);
        if node["isEnabled"] == false {
            out += " disabled";
        }
        let actions: Vec<_> = node["actions"].as_array().into_iter().flatten().collect();
        if !actions.is_empty() {
            let actions: Vec<_> = actions.into_iter().map(word).collect();
            let _ = write!(out, " ({})", actions.join(", "));
        }
        out.push('\n');
        let children = node["children"].as_array().into_iter().flatten();
        open.extend(children.rev().map(|child| (depth + 1, child)));
    }
    Ok(out)
}

/// Only the user can read the file: it shows their screen.
fn save(value: &Value, output: Option<PathBuf>) -> Result<PathBuf> {
    let data = value["data"].as_str().context("Nekox sent no picture")?;
    let data = BASE64_STANDARD
        .decode(data)
        .context("Nekox sent a broken picture")?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).mode(0o600);
    let path = match output {
        Some(path) => {
            options.create(true).truncate(true);
            path
        }
        None => {
            options.create_new(true);
            let suffix = match value["mimeType"].as_str() {
                Some("image/png") => "png",
                Some("image/jpeg") => "jpg",
                other => bail!("Nekox sent a picture of an unknown type: {other:?}"),
            };
            let id = Uuid::new_v4().simple().to_string();
            std::env::temp_dir().join(format!("axon-mac-{}.{suffix}", &id[..12]))
        }
    };
    let path = std::path::absolute(path)?;
    options
        .open(&path)
        .and_then(|mut file| file.write_all(&data))
        .with_context(|| format!("cannot write {}", path.display()))?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Command};
    use clap::Parser;

    fn parse(args: &[&str]) -> Result<Mac, clap::Error> {
        let args = ["axon", "mac"].into_iter().chain(args.iter().copied());
        let cli = Cli::try_parse_from(args)?;
        // A global option of the same name would take the value as well.
        assert!(cli.url.is_none() && cli.token.is_none() && cli.config.is_none());
        match cli.command {
            Command::Mac(mac) => Ok(mac),
            _ => panic!("expected mac"),
        }
    }

    #[test]
    fn arguments_become_the_agreed_parameters() {
        for (args, action, params) in [
            (&["status"][..], "status", json!({})),
            (&["windows", "--json"], "windows", json!({})),
            (&["shot"], "screenshot", json!({})),
            (
                &["shot", "--window", "7"],
                "screenshot",
                json!({"windowId":7}),
            ),
            (
                &["shot", "--display", "1"],
                "screenshot",
                json!({"display":1}),
            ),
            (
                &["tree", "--window", "7", "--depth", "3"],
                "tree",
                json!({"windowId":7,"depth":3}),
            ),
            (
                &["press", "e4", "--snapshot", "s1"],
                "press",
                json!({"snapshot":"s1","id":"e4"}),
            ),
            (
                &["press", "e4", "--snapshot", "s1", "--action", "AXShowMenu"],
                "press",
                json!({"snapshot":"s1","id":"e4","action":"AXShowMenu"}),
            ),
            (
                &["set", "e4", "-1", "--snapshot", "s1"],
                "set",
                json!({"snapshot":"s1","id":"e4","text":"-1"}),
            ),
            (
                &["click", "-10.5", "20"],
                "click",
                json!({"x":-10.5,"y":20.0}),
            ),
            (
                &["click", "1", "2", "--button", "right", "--count", "2"],
                "click",
                json!({"x":1.0,"y":2.0,"button":"right","count":2}),
            ),
            (
                &["scroll", "1", "2", "--dy", "-30"],
                "scroll",
                json!({"x":1.0,"y":2.0,"dx":0.0,"dy":-30.0}),
            ),
            (&["type", "--help me"], "type", json!({"text":"--help me"})),
            (
                &["key", "cmd+shift+p"],
                "key",
                json!({"keys":"cmd+shift+p"}),
            ),
            (&["open", "--app", "Notes"], "open", json!({"app":"Notes"})),
            (
                &["open", "https://a.b"],
                "open",
                json!({"url":"https://a.b"}),
            ),
            (
                &["shortcut", "Log", "--input", "x"],
                "shortcut",
                json!({"name":"Log","input":"x"}),
            ),
            (&["script", "beep"], "script", json!({"source":"beep"})),
        ] {
            let mac = parse(args).unwrap_or_else(|e| panic!("{args:?}: {e}"));
            let (name, got) = mac.action.call().unwrap();
            assert_eq!((name, Value::Object(got)), (action, params), "{args:?}");
            assert_eq!((mac.host, mac.timeout), (None, 90));
        }
        let mac = parse(&["tree", "--host", "MINI", "--timeout", "300"]).unwrap();
        assert_eq!((mac.host.as_deref(), mac.timeout), (Some("mini"), 300));
        for bad in [
            &["open"][..],
            &["open", "--app", "a", "b"],
            &["scroll", "1", "2"],
            &["shot", "--window", "1", "--display", "1"],
            &["press", "e4"],
            &["status", "--timeout", "301"],
            &["status", "--timeout", "0"],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_tree_is_indented_text() {
        let value = json!({"snapshot": "s1", "root": {
            "id": "e1", "role": "AXWindow", "title": "In\u{1b}box", "isEnabled": true,
            "frame": {"x": 0, "y": 25.4, "width": 800, "height": 600}, "actions": [],
            "children": [
                {"id": "e2", "role": "AXGroup", "title": "", "children": [
                    {"id": "e3", "role": "AXTextField", "title": "To", "value": "a\nb",
                     "isEnabled": true, "actions": ["AXConfirm"], "children": []},
                ]},
                {"id": "e4", "role": "AXTextField", "title": "Password", "value": null,
                 "isSecure": true},
                {"id": "e5", "role": "AXButton", "title": "Send", "isEnabled": false,
                 "actions": ["AXPress", "AXShowMenu"]},
                {"id": "e6", "role": "AXTextArea", "value": "x".repeat(300)},
                {"id": "e7", "role": "AXCheckBox", "value": 1},
            ],
        }});
        let long = "x".repeat(MAX_TEXT);
        assert_eq!(
            tree(&value).unwrap(),
            format!(
                "snapshot s1\n\
                 e1 AXWindow \"In box\" [0,25 800x600]\n\
                 \x20 e2 AXGroup\n\
                 \x20   e3 AXTextField \"To\" = \"a b\" (AXConfirm)\n\
                 \x20 e4 AXTextField \"Password\" = (password)\n\
                 \x20 e5 AXButton \"Send\" disabled (AXPress, AXShowMenu)\n\
                 \x20 e6 AXTextArea = \"{long}…\"\n\
                 \x20 e7 AXCheckBox = \"1\"\n"
            )
        );
        assert!(tree(&json!({})).is_err());
    }

    #[test]
    fn windows_and_status_are_short() {
        let value = json!([
            {"windowId": 7, "app": "Notes", "bundleId": "com.apple.Notes", "title": "a",
             "frame": {"x": -5, "y": 0, "width": 10, "height": 20}, "isFront": true},
            {"windowId": 8, "app": "Mail", "title": "b", "isFront": false},
        ]);
        assert_eq!(
            windows(&value).unwrap(),
            "7  Notes  \"a\" [-5,0 10x20]  front\n8  Mail  \"b\"\n"
        );
        let value = json!({"enabled": true, "permissions": {"screen": false,
            "accessibility": true}, "isLocked": false, "frontApp": "Notes"});
        assert_eq!(
            status(&value),
            "desktop control: on\nscreen recording: not allowed\naccessibility: allowed\n\
             screen: unlocked\nfront app: Notes\n"
        );
    }

    #[test]
    fn a_picture_becomes_a_private_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.png");
        let value = json!({"mimeType": "image/png", "data": BASE64_STANDARD.encode("picture")});
        assert_eq!(save(&value, Some(path.clone())).unwrap(), path);
        assert_eq!(std::fs::read(&path).unwrap(), b"picture");
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(save(&json!({"mimeType": "image/png", "data": "%"}), Some(path)).is_err());
        assert!(save(&json!({"mimeType": "text/html", "data": ""}), None).is_err());
    }

    #[test]
    fn errors_say_what_to_do() {
        let error = |code: &str, message: &str| InvokeError {
            code: code.into(),
            message: message.into(),
        };
        let text = explain(&error("disabled", ""), "mini").to_string();
        assert!(text.starts_with("disabled: ") && text.contains("on mini. Ask the user"));
        let text = explain(&error("permission", "Screen\nRecording"), "mini").to_string();
        assert!(text.ends_with("(Screen Recording)"), "{text}");
        assert!(
            explain(&error("new", ""), "mini")
                .to_string()
                .starts_with("new: ")
        );
    }
}
