use crate::{PromptQuestion, PromptQuestionOption};
use serde_json::Value;
use std::borrow::Cow;

// Some agents serialize the arguments, questions or options a second time.
fn decoded(v: &Value) -> Cow<'_, Value> {
    if let Some(s) = v.as_str()
        && let Ok(parsed) = serde_json::from_str(s)
    {
        return Cow::Owned(parsed);
    }
    Cow::Borrowed(v)
}

fn field<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or_default().trim()
}

pub fn parse_ask_questions(input: &Value) -> Vec<PromptQuestion> {
    let obj = decoded(input);
    let raw = decoded(&obj["questions"]);
    let items = match raw.as_ref() {
        Value::Array(a) => a.as_slice(),
        v @ Value::Object(_) => std::slice::from_ref(v),
        _ => return vec![],
    };
    let mut out = Vec::new();
    for (i, q) in items.iter().enumerate() {
        let text = [field(q, "question"), field(q, "title")]
            .into_iter()
            .find(|s| !s.is_empty());
        let Some(text) = text else { continue };
        let opts = decoded(&q["options"]);
        let Some(opts) = opts.as_array() else {
            continue;
        };
        let mut options = Vec::new();
        for (j, option) in opts.iter().enumerate() {
            let label = option
                .as_str()
                .unwrap_or_else(|| field(option, "label"))
                .trim();
            if label.is_empty() {
                continue;
            }
            options.push(PromptQuestionOption {
                id: match field(option, "id") {
                    "" => format!("opt-{}", j + 1),
                    id => id.into(),
                },
                label: label.into(),
                description: field(option, "description").into(),
            });
        }
        if !options.is_empty() {
            out.push(PromptQuestion {
                id: match field(q, "id") {
                    "" => format!("q{}", i + 1),
                    id => id.into(),
                },
                question: text.into(),
                header: field(q, "header").into(),
                multi_select: q["multiSelect"]
                    .as_bool()
                    .or_else(|| q["is_multi_select"].as_bool())
                    .unwrap_or(false),
                options,
            });
        }
    }
    out
}

#[test]
fn nested_inputs_preserve_positions_and_explicit_ids() {
    use serde_json::json;
    let raw = json!({"questions":json!({"title":"Pick","is_multi_select":true,"options":json!([""," one ",{"id":"x","label":"two"}]).to_string()}).to_string()});
    let qs = parse_ask_questions(&json!(raw.to_string()));
    assert_eq!(qs[0].id, "q1");
    assert!(qs[0].multi_select);
    assert_eq!(qs[0].options[0].id, "opt-2");
    assert_eq!(qs[0].options[1].id, "x");
    assert!(parse_ask_questions(&json!({"questions":[null,{"question":"?"}]})).is_empty());
}
