//! Plain diagnostic text for alert details only. Never use this as PTY input.
const MASK: &str = "[redacted]";
const LINE_LIMIT: usize = 160;

/// Walk the original capture so a PEM header or an OSC opener outside the
/// retained window still protects everything up to its terminator.
/// Mask what looks like a credential in the last lines of captured output.
pub fn redact(lines: &[String]) -> Vec<String> {
    let start = lines.len().saturating_sub(20);
    let mut result = Vec::with_capacity(lines.len() - start);
    let mut terminal = Terminal::Text;
    let mut private = false;
    for (index, line) in lines.iter().enumerate() {
        let text = terminal.clean(line);
        let was_private = private;
        let mut marker = false;
        for part in text.split("-----") {
            let label = part.trim();
            if label.ends_with("PRIVATE KEY") {
                if label.starts_with("BEGIN ") {
                    private = true;
                    marker = true;
                } else if label.starts_with("END ") {
                    // A capture can also *start* halfway through a key.
                    if !private {
                        result.fill(MASK.to_owned());
                    }
                    private = false;
                    marker = true;
                }
            }
        }
        if index >= start {
            result.push(if was_private || marker {
                MASK.to_owned()
            } else {
                scrub_opaque(&scrub(&text))
                    .chars()
                    .take(LINE_LIMIT)
                    .collect()
            });
        }
    }
    result
}

/// Mask only named credentials, bearer tokens and passwords in URLs. Unlike
/// `redact`, it keeps long paths and hashes readable.
pub fn redact_line(line: &str) -> String {
    scrub(&Terminal::Text.clean(line))
}

#[derive(Clone, Copy)]
enum Terminal {
    Text,
    Escape,
    Csi,
    StringBody,
    StringEscape,
}

impl Terminal {
    fn clean(&mut self, line: &str) -> String {
        use Terminal::*;
        let mut out = String::new();
        for c in line.chars() {
            *self = match (*self, c) {
                (StringBody | StringEscape, '\x07' | '\u{9c}') | (StringEscape, '\\') => Text,
                (StringBody | StringEscape, '\x1b') => StringEscape,
                (StringBody | StringEscape, _) => StringBody,
                (_, '\x1b') => Escape,
                (Escape, '[') | (_, '\u{9b}') => Csi,
                (Escape, ']' | 'P' | 'X' | '^' | '_')
                | (_, '\u{90}' | '\u{98}' | '\u{9d}'..='\u{9f}') => StringBody,
                (Escape, ' '..='/') => Escape,
                (Escape, _) | (Csi, '@'..='~') => Text,
                (Csi, _) => Csi,
                (Text, _) => {
                    match c {
                        '\r' | '\n' | '\t' | '\u{2028}' | '\u{2029}' => out.push(' '),
                        '\u{200b}'..='\u{200f}'
                        | '\u{202a}'..='\u{202e}'
                        | '\u{2066}'..='\u{2069}'
                        | '\u{feff}' => {}
                        _ if !c.is_control() => out.push(c),
                        _ => {}
                    }
                    Text
                }
            };
        }
        out
    }
}

fn sensitive(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    [
        "token", "secret", "password", "api_key", "api-key", "apikey",
    ]
    .into_iter()
    .any(|key| {
        name.strip_suffix(key)
            .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with(['_', '-']))
    })
}

/// Find the start of the value, preserving spaces, quoted JSON field names
/// and the name of an authorization scheme.
fn value_start<'a>(name: &str, rest: &'a str) -> Option<&'a str> {
    if name.eq_ignore_ascii_case("bearer") && rest.starts_with(char::is_whitespace) {
        return Some(rest.trim_start());
    }
    if !sensitive(name) {
        return None;
    }
    let after = rest.strip_prefix(['"', '\'']).unwrap_or(rest).trim_start();
    let value = after.strip_prefix(['=', ':'])?.trim_start();
    if let Some(scheme) = value.get(..6)
        && scheme.eq_ignore_ascii_case("bearer")
        && value[6..].starts_with(char::is_whitespace)
    {
        return Some(value[6..].trim_start());
    }
    Some(value)
}

fn skip_value(value: &str) -> &str {
    if let Some(quote @ ('"' | '\'')) = value.chars().next() {
        let mut escaped = false;
        for (at, c) in value.char_indices().skip(1) {
            if !escaped && c == quote {
                return &value[at + 1..];
            }
            escaped = !escaped && c == '\\';
        }
        return "";
    }
    let end = value.find(|c: char| c.is_whitespace() || matches!(c, '&' | ';' | ',' | '"' | '\''));
    &value[end.unwrap_or(value.len())..]
}

fn scrub(mut rest: &str) -> String {
    let mut out = String::new();
    while !rest.is_empty() {
        if let Some(url) = rest.strip_prefix("//") {
            let authority = url
                .split(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#'))
                .next()
                .unwrap_or_default();
            if let Some(at) = authority.rfind('@') {
                out.push_str("//[redacted]");
                rest = &url[at..];
                continue;
            }
        }
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-'))
            .unwrap_or(rest.len());
        let (name, after) = rest.split_at(end);
        if name.is_empty() {
            let c = rest.chars().next().unwrap();
            out.push(c);
            rest = &rest[c.len_utf8()..];
        } else if let Some(pass) = after.strip_prefix(':')
            && let Some(at) =
                pass.find(|c: char| c.is_whitespace() || matches!(c, ':' | '/' | '?' | '#' | '@'))
            && pass[at..].starts_with('@')
        {
            out.push_str(MASK);
            rest = &pass[at..];
        } else if let Some(value) = value_start(name, after) {
            out.push_str(&rest[..rest.len() - value.len()]);
            out.push_str(MASK);
            rest = skip_value(value);
        } else {
            out.push_str(name);
            rest = after;
        }
    }
    out
}

/// Scan each base64-like run once, after protecting all named assignments.
/// Avoid treating a whole ordinary source path as an opaque credential.
fn scrub_opaque(text: &str) -> String {
    let boundary = |c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-' | '+' | '/');
    let mut out = String::new();
    for part in text.split_inclusive(boundary) {
        let run = part.trim_end_matches(boundary);
        let opaque = run.len() >= 32
            && (run.split('/').any(|word| word.len() >= 32)
                || run.contains('+')
                || (run.bytes().any(|b| b.is_ascii_uppercase())
                    && run.bytes().any(|b| b.is_ascii_digit())));
        if opaque {
            out.push_str(MASK);
            out.push_str(&part[run.len()..]);
        } else {
            out.push_str(part);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(line: &str, expected: &str) {
        let clean = redact(&[line.to_owned()]);
        assert_eq!(clean, [expected]);
        // The target cleans captures and the initiating node cleans pushes.
        assert_eq!(redact(&clean), clean);
    }

    #[test]
    fn preserves_diagnostics_and_removes_terminal_sequences() {
        check(
            "\x1b[1;31merror[E0308]\x1b[0m: mismatched types in src/main.rs:42",
            "error[E0308]: mismatched types in src/main.rs:42",
        );
        check("Allow bash? (y/n)\x07", "Allow bash? (y/n)");
        check("Error: connection refused", "Error: connection refused");
        check(
            "\x1b]8;;https://hidden.invalid\x1b\\file.rs\x1b]8;;\x1b\\: 连接失败",
            "file.rs: 连接失败",
        );
        check("\x1b]52;c;hidden\x07ok\u{9b}0m\u{202e}\x00\x1b[201~", "ok");
        check("a\tb\rc\nd", "a b c d");
        check("to\x1b[0mken=hidden", "token=[redacted]");
        check(
            "crates/axon-dispatch/src/watchdog/redaction.rs:17",
            "crates/axon-dispatch/src/watchdog/redaction.rs:17",
        );
        assert_eq!(
            redact(&["start\x1bPpayload".into(), "more\x1b\\end".into()]),
            ["start", "end"]
        );
    }

    #[test]
    fn handles_case_spaces_separators_and_quoted_secrets() {
        check(
            "Authorization: BeArEr\tabc.xyz+/= refused",
            "Authorization: BeArEr [redacted] refused",
        );
        check(
            "TOKEN =   hidden  SECRET=two password=three api_key=four ok",
            "TOKEN =   [redacted]  SECRET=[redacted] password=[redacted] api_key=[redacted] ok",
        );
        check(
            "ACCESS_TOKEN=Bearer value, X-API-Key: 'two words'",
            "ACCESS_TOKEN=Bearer [redacted], X-API-Key: [redacted]",
        );
        check(
            r#"{"password": "fake \"secret\" value", "code": 403}"#,
            r#"{"password": [redacted], "code": 403}"#,
        );
        check("foo --token=hidden; next", "foo --token=[redacted]; next");
        check(
            "tokenizer.rs: missing token in parser",
            "tokenizer.rs: missing token in parser",
        );
    }

    #[test]
    fn protects_url_authority_and_query_without_hiding_the_host() {
        check(
            "failed postgres://user:pass@host:5432/db?token=key&arg=2",
            "failed postgres://[redacted]@host:5432/db?token=[redacted]&arg=2",
        );
        check(
            "https://name:p%40ss@host/a https://name:other@host/b",
            "https://[redacted]@host/a https://[redacted]@host/b",
        );
        check("user:pass@host:1234", "[redacted]@host:1234");
    }

    #[test]
    fn recognizes_private_blocks_outside_the_retained_tail() {
        let mut lines = vec!["-----BEGIN OPENSSH PRIVATE KEY-----".to_owned()];
        lines.extend(vec!["short".to_owned(); 22]);
        lines.extend([
            "-----END OPENSSH PRIVATE KEY-----".to_owned(),
            "done".to_owned(),
        ]);
        let tail = redact(&lines);
        assert_eq!(tail.len(), 20);
        assert!(tail[..19].iter().all(|line| line == MASK));
        assert_eq!(tail.last().unwrap(), "done");
        assert_eq!(
            redact(&["short".into(), "-----END RSA PRIVATE KEY-----".into()]),
            [MASK, MASK]
        );
        assert_eq!(
            redact(&["-----BEGIN PRIVATE KEY-----".into(), "short".into()]),
            [MASK, MASK]
        );
    }

    #[test]
    fn bounds_unicode_after_masking_opaque_runs() {
        check(
            &format!("key {} failed", "aB9+/".repeat(12)),
            "key [redacted] failed",
        );
        check(&format!("digest {}", "a".repeat(80)), "digest [redacted]");
        check(&"文".repeat(200), &"文".repeat(160));
        let prefix = "文".repeat(150);
        check(
            &format!("{prefix}{}", "a".repeat(80)),
            &format!("{prefix}[redacted]"),
        );
    }
}
