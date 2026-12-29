//! Markdown as one line of plain text, for notices that cannot show styles.
use std::collections::HashMap;

use crate::clip_line;

/// Drops the marks and the addresses of links. Code stays as it is, and so do file patterns such as
/// `**/*.rs`. Works for text that was cut anywhere, and only looks at the start of a long one.
/// Text that consists of marks alone stays, so only empty text gives an empty line.
pub fn plain_line(markdown: &str, limit: usize) -> String {
    let markdown = markdown.trim_start();
    // Addresses take room that is not shown.
    let cut = markdown.char_indices().nth(limit * 4 + 500);
    let start = cut.map_or(markdown, |(at, _)| &markdown[..at]);
    let mut out = String::new();
    let mut fenced = false;
    for line in start.lines() {
        let trimmed = line.trim();
        if is_fence(trimmed) {
            fenced = !fenced;
        } else if fenced {
            out.push_str(line);
        } else if !is_rule(trimmed) {
            inline(block(trimmed), &mut out);
        }
        out.push('\n');
    }
    if cut.is_some() {
        out.push('…');
    }
    let line = clip_line(&out, limit);
    if !line.trim_matches(['…', ' ']).is_empty() {
        return line;
    }
    // A block of code that was made one line, and cut before its end.
    let code = clip_line(start.trim_start_matches(['`', '~']), limit);
    if code.is_empty() {
        return clip_line(start, limit);
    }
    code
}

/// Behind the marks only the name of a language can follow.
fn is_fence(line: &str) -> bool {
    line.starts_with("~~~")
        || line
            .strip_prefix("```")
            .is_some_and(|name| !name.trim_start_matches('`').contains('`'))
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
    let line: Vec<char> = line.chars().collect();
    let after_link = links(&line);
    // Where the text of a link ends, and where the line goes on after its address.
    let mut ends = HashMap::new();
    let mut previous = ' ';
    let mut at = 0;
    while let Some(&c) = line.get(at) {
        if let Some(next) = ends.remove(&at) {
            at = next;
            previous = ')';
            continue;
        }
        // One at a time only matters for what can begin or end a link.
        let run = match c {
            '`' | '*' | '~' => line[at..].iter().take_while(|next| **next == c).count(),
            _ => 1,
        };
        let after = at + run;
        let next = line.get(after).copied().unwrap_or(' ');
        match c {
            '`' => {
                // The code ends with as many of them.
                let mut end = after;
                while end < line.len() {
                    let same = line[end..].iter().take_while(|next| **next == '`').count();
                    if same == run {
                        break;
                    }
                    end += same.max(1);
                }
                at = after;
                if end < line.len() {
                    out.extend(&line[after..end]);
                    previous = line[end - 1];
                    at = end + run;
                }
                continue;
            }
            '*' | '~' if is_emphasis(c, run, previous, next) => {}
            '!' if after_link.contains_key(&after) => {}
            '[' if let Some((end, next)) = after_link.get(&at) => {
                ends.insert(*end, *next);
                previous = ' ';
            }
            _ => {
                out.extend(&line[at..after]);
                previous = c;
            }
        }
        at = after;
    }
}

/// By where a link begins: the end of its text, and what follows its address, which may be cut off.
fn links(line: &[char]) -> HashMap<usize, (usize, usize)> {
    let (mut texts, mut addresses) = (vec![], vec![]);
    let (mut links, mut closed) = (HashMap::new(), HashMap::new());
    for (at, c) in line.iter().enumerate() {
        match c {
            '[' => texts.push(at),
            ']' => {
                if let Some(start) = texts.pop()
                    && line.get(at + 1) == Some(&'(')
                {
                    links.insert(start, (at, line.len()));
                }
            }
            '(' => addresses.push(at),
            ')' => {
                if let Some(start) = addresses.pop() {
                    closed.insert(start, at + 1);
                }
            }
            _ => {}
        }
    }
    for (end, next) in links.values_mut() {
        *next = closed.get(&(*end + 1)).copied().unwrap_or(*next);
    }
    links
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
        ("a](b) foo[(c) !] [[x]](y)", "a](b) foo[(c) !] [x]"),
        ("```sh rm **/*.log ``` ok", "sh rm **/*.log ok"),
        ("```sh rm **/*.log", "sh rm **/*.log"),
        ("~~~ one two", "one two"),
        ("```", "```"),
        ("---", "---"),
        ("", ""),
    ] {
        assert_eq!(plain_line(markdown, 160), plain, "{markdown}");
    }
    assert_eq!(plain_line("**一二三四**", 3), "一二…");
}

#[test]
fn a_huge_line_takes_no_time() {
    let nested = format!("{}x{}", "[".repeat(50_000), "](y)".repeat(50_000));
    for text in [
        "[".repeat(50_000),
        "`a``".repeat(50_000),
        "*a ".repeat(50_000),
        nested,
    ] {
        let began = std::time::Instant::now();
        assert!(plain_line(&text, 160).chars().count() <= 160);
        let took = began.elapsed();
        assert!(took < std::time::Duration::from_millis(10), "{took:?}");
    }
    // An address longer than the notice does not hide that there is more.
    let text = format!("[log](https://e.com/{}) end", "a".repeat(5000));
    assert_eq!(plain_line(&text, 160), "log …");
}
