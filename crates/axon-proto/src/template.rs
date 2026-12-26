//! Templates: a command and a first prompt, started in a new window with a few
//! keys. Each host has its own.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::address::PaneKey;

/// Longer window names only get cut off in the sidebar.
const WINDOW_NAME_MAX: usize = 60;
/// Linux takes 128 KiB for one argument.
const RENDERED_MAX: usize = 96 << 10;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TemplatePlace {
    pub session_id: String,
    /// Used if the session is gone by the time of the launch.
    pub session_name: String,
    pub cwd: String,
}

/// What the user writes. Saving replaces all of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TemplateInput {
    pub name: String,
    /// As typed at the prompt of the user's shell, so the aliases of zsh and
    /// bash work.
    pub command: String,
    /// Goes to the command as its last argument. `{name}` is a parameter.
    #[serde(default)]
    pub prompt: String,
    /// Without it, the template opens where the user is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<TemplatePlace>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Template {
    pub id: String,
    pub name: String,
    pub command: String,
    pub prompt: String,
    /// The parameters of the prompt, each once, in order.
    pub params: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<TemplatePlace>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemplatesResponse {
    pub templates: Vec<Template>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StartTemplateRequest {
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    /// Needed unless the template has a place. Given anyway, it wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
}

enum Piece<'a> {
    Text(&'a str),
    Param(&'a str),
}

/// Letters of any language, digits, `_` and `-`, not starting with a digit or
/// `-`. Everything else in braces, such as JSON, stays as it is.
fn is_param(name: &str) -> bool {
    name.starts_with(|c: char| c.is_alphabetic() || c == '_')
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
}

fn pieces(prompt: &str) -> Vec<Piece<'_>> {
    let mut found = Vec::new();
    let mut start = 0;
    for (open, _) in prompt.match_indices('{') {
        let inner = &prompt[open + 1..];
        if let Some(name) = inner.find('}').map(|end| &inner[..end])
            && is_param(name)
        {
            found.push(Piece::Text(&prompt[start..open]));
            found.push(Piece::Param(name));
            start = open + name.len() + 2;
        }
    }
    found.push(Piece::Text(&prompt[start..]));
    found
}

pub fn template_params(prompt: &str) -> Vec<String> {
    let mut params: Vec<String> = Vec::new();
    for piece in pieces(prompt) {
        if let Piece::Param(name) = piece
            && !params.iter().any(|p| p == name)
        {
            params.push(name.to_owned());
        }
    }
    params
}

impl Template {
    /// The prompt with its parameters filled in. Braces in a value stay text.
    pub fn render(&self, values: &BTreeMap<String, String>) -> Result<String, String> {
        if let Some(extra) = values.keys().find(|key| !self.params.contains(key)) {
            return Err(format!("this template has no parameter \"{extra}\""));
        }
        let mut prompt = String::new();
        for piece in pieces(&self.prompt) {
            match piece {
                Piece::Text(text) => prompt.push_str(text),
                Piece::Param(name) => match values.get(name).map(|value| value.trim()) {
                    Some(value) if !value.is_empty() => prompt.push_str(value),
                    _ => return Err(format!("missing parameter \"{name}\"")),
                },
            }
            if prompt.len() > RENDERED_MAX {
                return Err("the prompt is too long".into());
            }
        }
        if prompt.contains('\0') {
            return Err("the prompt has an invalid character".into());
        }
        let prompt = prompt.trim();
        // The command would take it for an option.
        if prompt.starts_with('-') {
            return Err("the prompt cannot start with \"-\"".into());
        }
        Ok(prompt.to_owned())
    }

    /// The name of the new window, such as `Review PR 480`.
    pub fn window_name(&self, values: &BTreeMap<String, String>) -> String {
        let mut name = self.name.clone();
        for value in self.params.iter().filter_map(|param| values.get(param)) {
            name.push(' ');
            name.push_str(value);
        }
        let name: String = name
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let name = name.split_whitespace().collect::<Vec<_>>().join(" ");
        if name.chars().count() <= WINDOW_NAME_MAX {
            return name;
        }
        let cut: String = name.chars().take(WINDOW_NAME_MAX - 1).collect();
        format!("{}…", cut.trim_end())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template(prompt: &str) -> Template {
        Template {
            id: "t".into(),
            name: "Review PR".into(),
            command: "clt".into(),
            prompt: prompt.into(),
            params: template_params(prompt),
            place: None,
        }
    }

    fn values(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn only_names_in_braces_are_parameters() {
        assert_eq!(template_params("/review-pr {pr}"), ["pr"]);
        assert_eq!(
            template_params("{分支} to {base-1}, {分支}"),
            ["分支", "base-1"]
        );
        assert_eq!(template_params("{{pr}}"), ["pr"]);
        for text in [
            "",
            "{}",
            "{ pr }",
            "{1}",
            r#"{"a":1}"#,
            "{pr",
            "pr}",
            "{-x}",
        ] {
            assert!(template_params(text).is_empty(), "{text}");
        }
    }

    #[test]
    fn rendering_fills_each_parameter_once() {
        let t = template("{a} and {b} and {a} in {\"json\":1}");
        assert_eq!(
            t.render(&values(&[("a", " {b} "), ("b", "$HOME `x`")])),
            Ok("{b} and $HOME `x` and {b} in {\"json\":1}".into())
        );
        assert!(t.render(&values(&[("a", "1")])).is_err());
        assert!(t.render(&values(&[("a", "1"), ("b", " ")])).is_err());
        assert!(template("hi").render(&values(&[("a", "1")])).is_err());
        assert_eq!(template("").render(&values(&[])), Ok(String::new()));
        assert!(template("{a}").render(&values(&[("a", "--help")])).is_err());
        assert!(template("{a}").render(&values(&[("a", "1\0")])).is_err());
        let long = "x".repeat(RENDERED_MAX / 2);
        assert!(template("{a}").render(&values(&[("a", &long)])).is_ok());
        assert!(
            template("{a}{a}{a}")
                .render(&values(&[("a", &long)]))
                .is_err()
        );
    }

    #[test]
    fn window_names_have_the_values_and_stay_short() {
        let t = template("/review-pr {pr}");
        assert_eq!(t.window_name(&values(&[("pr", "480")])), "Review PR 480");
        assert_eq!(
            t.window_name(&values(&[("pr", "a\n\tb ")])),
            "Review PR a b"
        );
        let long = t.window_name(&values(&[("pr", &"长".repeat(200))]));
        assert_eq!(long.chars().count(), WINDOW_NAME_MAX);
        assert!(long.ends_with('…'));
    }

    #[test]
    fn wire_format() {
        let place = serde_json::json!({"sessionId":"s","sessionName":"work","cwd":"/w"});
        let input: TemplateInput = serde_json::from_value(
            serde_json::json!({"name":"n","command":"c","prompt":"p","place":place}),
        )
        .unwrap();
        assert_eq!(input.place.unwrap().session_name, "work");
        let value = serde_json::to_value(template("{pr}")).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"id":"t","name":"Review PR","command":"clt","prompt":"{pr}","params":["pr"]})
        );
        assert!(
            serde_json::from_value::<TemplateInput>(
                serde_json::json!({"name":"n","command":"c","profile":"x"})
            )
            .is_err()
        );
    }
}
