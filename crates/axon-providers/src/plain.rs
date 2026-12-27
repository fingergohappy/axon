//! Markdown as one line of plain text, for notices that cannot show styles.
use crate::clip_line;

/// Drops the marks and the addresses of links. Code stays as it is, and so do file patterns such as
/// `**/*.rs`. Works for text that was cut anywhere.
pub fn plain_line(markdown: &str, limit: usize) -> String {
    let mut out = String::new();
    let mut fenced = false;
    for line in markdown.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            fenced = !fenced;
        } else if fenced {
            out.push_str(line);
        } else if !is_rule(trimmed) {
            inline(block(trimmed), &mut out);
        }
        out.push('\n');
    }
    clip_line(&out, limit)
}

/// A line under a heading or between paragraphs, or the one below the head of a table.
fn is_rule(line: &str) -> bool {
    line.chars().filter(|c| "-*_=".contains(*c)).count() >= 3
        && line.chars().all(|c| "-*_=|: ".contains(c))
}

/// Without what makes the line a heading, a quote or an item of a list. Numbers stay.
fn block(mut line: &str) -> &str {
    while let Some(rest) = line.strip_prefix('>') {
        line = rest.trim_start();
    }
    let heading = line.trim_start_matches('#');
    if (1..=6).contains(&(line.len() - heading.len())) && heading.starts_with(' ') {
        return heading.trim_start();
    }
    for mark in ["- ", "* ", "+ "] {
        if let Some(item) = line.strip_prefix(mark) {
            let boxes = ["[ ] ", "[x] ", "[X] "];
            let task = boxes.iter().find_map(|b| item.strip_prefix(b));
            return task.unwrap_or(item).trim_start();
        }
    }
    line
}

fn inline(line: &str, out: &mut String) {
    let mut rest = line;
    let mut previous = ' ';
    while let Some(c) = rest.chars().next() {
        let run = rest.len() - rest.trim_start_matches(c).len();
        let (marks, after) = rest.split_at(run);
        let next = after.chars().next().unwrap_or(' ');
        match c {
            '`' => {
                // The code ends with as many of them.
                let end = after
                    .match_indices(marks)
                    .map(|(at, _)| at)
                    .find(|at| !after[..*at].ends_with('`') && !after[at + run..].starts_with('`'));
                let code = end.map_or("", |at| &after[..at]);
                out.push_str(code);
                rest = end.map_or(after, |at| &after[at + run..]);
                previous = code.chars().last().unwrap_or(previous);
                continue;
            }
            '*' | '~' if is_emphasis(c, run, previous, next) => {
                rest = after;
                continue;
            }
            '!' if run == 1 && link(after).is_some() => {
                rest = after;
                continue;
            }
            '[' => {
                if let Some((text, after)) = link(rest) {
                    inline(text, out);
                    rest = after;
                    previous = ')';
                    continue;
                }
            }
            _ => {}
        }
        // One at a time only matters for what can begin a link.
        let taken = if matches!(c, '[' | '!') {
            c.len_utf8()
        } else {
            run
        };
        out.push_str(&rest[..taken]);
        rest = &rest[taken..];
        previous = c;
    }
}

fn is_emphasis(mark: char, run: usize, previous: char, next: char) -> bool {
    if mark == '~' {
        return run == 2 && !(previous.is_whitespace() && next.is_whitespace());
    }
    let is_path = |c| matches!(c, '/' | '.');
    let is_word = |c: char| c.is_ascii_alphanumeric();
    run <= 3
        && !(previous.is_whitespace() && next.is_whitespace())
        // `**/a`, `*.md` and `a/**`.
        && (!is_path(next) || can_end(previous))
        && previous != '/'
        && !(run == 1 && is_word(previous) && is_word(next))
}

/// Whether an emphasis can end after this.
fn can_end(c: char) -> bool {
    !c.is_whitespace() && !matches!(c, '/' | '.' | '(' | '"' | '\'' | ',' | '{')
}

/// The text of the link at the start, and what follows it. The address may be cut off.
fn link(text: &str) -> Option<(&str, &str)> {
    let mut depth = 0;
    let end = text.char_indices().find_map(|(at, c)| {
        match c {
            '[' => depth += 1,
            ']' => depth -= 1,
            _ => {}
        }
        (depth == 0).then_some(at)
    })?;
    let label = text.get(1..end)?;
    let address = text[end + 1..].strip_prefix('(')?;
    let mut depth = 1;
    let close = address.char_indices().find_map(|(at, c)| {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        (depth == 0).then_some(at)
    });
    Some((label, close.map_or("", |at| &address[at + 1..])))
}

#[test]
fn marks_and_addresses_are_gone_and_code_stays() {
    for (markdown, plain) in [
        (
            "**结论：**可以，*重点*是 `a*b*c`。",
            "结论：可以，重点是 a*b*c。",
        ),
        ("## 结果\n\n- **一**\n- [x] 二\n1. 三", "结果 一 二 1. 三"),
        (
            "见 [日志](https://e.com/a_(b)) 和 ![图](file:///a.png)",
            "见 日志 和 图",
        ),
        ("[**粗**链接](http://e.com \"t\")", "粗链接"),
        ("cut [here](https://e.com/lo", "cut here"),
        ("cut **here", "cut here"),
        ("cut `here", "cut here"),
        ("```sh\nrm **/*.log\n```\nok", "rm **/*.log ok"),
        (
            "see src/**/*.rs, **/*.swift and *.md",
            "see src/**/*.rs, **/*.swift and *.md",
        ),
        ("It is **done**.", "It is done."),
        ("2 * 3 = 2*3, ~~old~~ ~/new", "2 * 3 = 2*3, old ~/new"),
        ("``a`b`` and arr[0], [1]", "a`b and arr[0], [1]"),
        ("| a | b |\n|---|:-:|\n| 1 | 2 |", "| a | b | | 1 | 2 |"),
        (
            "> quote\n\n---\n__init__ snake_case #7",
            "quote __init__ snake_case #7",
        ),
        ("", ""),
    ] {
        assert_eq!(plain_line(markdown, 160), plain, "{markdown}");
    }
    assert_eq!(plain_line("**一二三四**", 3), "一二…");
}
