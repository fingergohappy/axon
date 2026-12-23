use super::ansi::{Color, colored_text};
use super::tail_lines;
use axon_proto::v1::QuotaWindow;
use regex::{Captures, Regex};
use std::sync::LazyLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Polarity {
    Used,
    Remaining,
}

/// Soft hints for status bars that omit explicit "used" or "left" labels.
#[derive(Clone, Copy, Debug, Default)]
pub struct ParseOptions {
    pub quota_polarity: Option<Polarity>,
    pub ctx_polarity: Option<Polarity>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WindowSnapshot {
    pub remaining_pct: u8,
    pub reset_in: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub context_used_pct: Option<u8>,
    pub context_tokens: String,
    pub five_hour: Option<WindowSnapshot>,
    pub weekly: Option<WindowSnapshot>,
}

const BARS: &str = "█▓▒░⣿⣾⣽⣻⢿⡿⣟⣯";
static METRIC: LazyLock<Regex> = LazyLock::new(|| {
    let separator = format!(r"[\s:{BARS}]*");
    let label = r"used|usage|已用|用|left|remaining|rem|available|avail|剩余|剩";
    let suffix = format!(r"{label}|\([^)]+\)|/\s*[0-9a-z<>.]+");
    Regex::new(&format!(
        r"(?ix)(?:^|[^a-z0-9_-])
        (?:(?<context>ctx|context)|(?:(?<group>[a-z0-9]+)[-_])?(?<window>5h|weekly|week|7d))
        {separator}(?:(?<prefix>{label}){separator})?(?<pct>[0-9]{{1,3}})%
        (?:\s*(?<first>{suffix}))?(?:\s*(?<second>{suffix}))?"
    ))
    .unwrap()
});
static PI_CONTEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^a-zA-Z0-9_./])([0-9]{1,3}(?:\.[0-9]+)?)%/([0-9]+(?:\.[0-9]+)?[kKM])\b")
        .unwrap()
});
static THIRD_PARTY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:claude|sonnet|opus|fable|haiku|gpt(?:[- ]?[0-9][\w.-]*)?|chatgpt|openai|anthropic|o[134]|deepseek|kimi|qwen|glm|3p)\b").unwrap()
});
static GEMINI: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bgemini\b").unwrap());

fn prefer_third_party(lines: &[&str], claude: bool) -> bool {
    for line in lines.iter().rev() {
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("quota:")
            || !(line.contains(['|', '│', '·'])
                || lower.contains("ctx")
                || lower.contains("context"))
        {
            continue;
        }
        for segment in line.split(['|', '│', '·']) {
            if METRIC
                .captures(segment)
                .is_some_and(|m| m.name("window").is_some())
            {
                continue;
            }
            if THIRD_PARTY.is_match(segment) {
                return true;
            }
            if GEMINI.is_match(segment) {
                return false;
            }
        }
    }
    claude
}

fn group_rank(group: &str, third_party: bool) -> u8 {
    match group {
        "3p" if third_party => 0,
        "gemini" if !third_party => 0,
        "" => 2,
        name if name.starts_with("gemini") != third_party => 1,
        _ => 3,
    }
}

fn infer_polarity(pct: u8, color: Color) -> Option<Polarity> {
    match (color, pct) {
        (Color::Green, ..=35) | (Color::Red, 65..) => Some(Polarity::Used),
        (Color::Green, 65..) | (Color::Red, ..=35) => Some(Polarity::Remaining),
        _ => None,
    }
}

struct Reading<'a> {
    pct: u8,
    detail: &'a str,
    polarity: Option<Polarity>,
}

impl<'a> Reading<'a> {
    fn parse(m: &Captures<'a>, colors: &[Color], agy: bool) -> Option<Self> {
        let digits = m.name("pct")?;
        let pct = digits.as_str().parse().ok()?;
        if pct > 100 {
            return None;
        }
        let mut polarity = None;
        let mut detail = "";
        // Prefix or suffix labels can be parenthesized. The other suffix
        // contains a token count for context, or a countdown for a window.
        for token in ["prefix", "first", "second"]
            .into_iter()
            .filter_map(|name| m.name(name))
        {
            let value = token.as_str().trim_matches(['(', ')', '/']).trim();
            let label = match value.to_ascii_lowercase().as_str() {
                "used" | "usage" | "已用" | "用" => Polarity::Used,
                "left" | "remaining" | "rem" | "available" | "avail" | "剩余" | "剩" => {
                    Polarity::Remaining
                }
                _ => {
                    if detail.is_empty() {
                        detail = value;
                    }
                    continue;
                }
            };
            polarity.get_or_insert(label);
        }

        let span = m.get(0)?;
        let mut color = colors[digits.start()];
        let mut has_bar = false;
        for (index, ch) in span.as_str().char_indices() {
            if BARS.contains(ch) {
                has_bar = true;
                if color == Color::Other {
                    color = colors[span.start() + index];
                }
            }
        }
        if m.name("context").is_some() && (has_bar || !detail.is_empty()) {
            polarity.get_or_insert(Polarity::Used);
        }
        if !agy {
            polarity = polarity.or_else(|| infer_polarity(pct, color));
        }
        Some(Self {
            pct,
            detail,
            polarity,
        })
    }

    fn quota(self, fallback: Option<Polarity>) -> WindowSnapshot {
        WindowSnapshot {
            remaining_pct: if self.polarity.or(fallback) == Some(Polarity::Used) {
                100 - self.pct
            } else {
                self.pct
            },
            reset_in: self.detail.into(),
        }
    }
}

/// Read the latest context, 5h and weekly metrics independently from the last
/// eight nonempty lines. Agy consistently displays used context and remaining
/// quota, so only an explicit label can reverse these defaults.
pub fn parse_from_screen(screen: &str, provider: &str, opts: ParseOptions) -> Option<Snapshot> {
    let (text, colors) = colored_text(screen);
    let lines = tail_lines(&text, 8);
    let agy = provider.trim().eq_ignore_ascii_case("agy");
    let claude = provider.trim().eq_ignore_ascii_case("claude");
    let third_party = prefer_third_party(&lines, claude);
    let mut result = Snapshot::default();
    let mut five = None;
    let mut week = None;
    for line in lines.into_iter().rev() {
        let start = line.as_ptr().addr() - text.as_ptr().addr();
        let mut ranks = [u8::MAX; 2];
        let mut best = [None, None];
        for m in METRIC.captures_iter(line) {
            let Some(reading) = Reading::parse(&m, &colors[start..], agy) else {
                continue;
            };
            if let Some(window) = m.name("window") {
                let i = usize::from(!window.as_str().eq_ignore_ascii_case("5h"));
                let group = m
                    .name("group")
                    .map_or("", |m| m.as_str())
                    .to_ascii_lowercase();
                let rank = group_rank(&group, third_party);
                if rank < ranks[i] {
                    ranks[i] = rank;
                    best[i] = Some(reading);
                }
            } else if result.context_used_pct.is_none() {
                let default = if claude {
                    Polarity::Remaining
                } else {
                    Polarity::Used
                };
                let hint = if agy { None } else { opts.ctx_polarity };
                let polarity = reading.polarity.or(hint).unwrap_or(default);
                result.context_used_pct = Some(if polarity == Polarity::Used {
                    reading.pct
                } else {
                    100 - reading.pct
                });
                result.context_tokens = reading.detail.into();
            }
        }
        let [h, w] = best;
        five = five.or(h);
        week = week.or(w);
        if result.context_used_pct.is_none()
            && line.contains("%/")
            // An uppercase /45M countdown belongs to the preceding quota.
            && let Some(m) = PI_CONTEXT.captures(&METRIC.replace_all(line, " "))
            && let Ok(pct) = m[1].parse::<f64>()
            && (0.0..=100.0).contains(&pct)
        {
            result.context_used_pct = Some(pct.round() as u8);
            result.context_tokens = m[2].into();
        }
        if result.context_used_pct.is_some() && five.is_some() && week.is_some() {
            break;
        }
    }
    if result.context_used_pct.is_none() && five.is_none() && week.is_none() {
        return None;
    }
    // The sibling's explicit or color-derived polarity outranks soft hints.
    let hint = if agy { None } else { opts.quota_polarity };
    let fallback = five
        .as_ref()
        .and_then(|r| r.polarity)
        .or_else(|| week.as_ref().and_then(|r| r.polarity))
        .or(hint);
    result.five_hour = five.map(|r| r.quota(fallback));
    result.weekly = week.map(|r| r.quota(fallback));
    Some(result)
}

fn windows(snapshot: Option<&Snapshot>) -> impl Iterator<Item = (&'static str, &WindowSnapshot)> {
    snapshot
        .into_iter()
        .flat_map(|s| [("5h", s.five_hour.as_ref()), ("7d", s.weekly.as_ref())])
        .filter_map(|(name, window)| Some((name, window?)))
}

pub fn format_quota_text(snapshot: Option<&Snapshot>) -> (String, u8) {
    windows(snapshot)
        .next()
        .map(|(name, w)| (format!("{name} {}%", w.remaining_pct), w.remaining_pct))
        .unwrap_or_default()
}

pub fn format_quota_windows(snapshot: Option<&Snapshot>) -> Vec<QuotaWindow> {
    windows(snapshot)
        .map(|(name, w)| QuotaWindow {
            window: name.into(),
            remaining_pct: w.remaining_pct,
            reset_in: w.reset_in.clone(),
        })
        .collect()
}
