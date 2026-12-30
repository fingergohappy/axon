use std::{collections::BTreeSet, fs, path::Path, path::PathBuf};

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use super::*;
use crate::language::with;

/// Letters of Chinese, and the punctuation between them.
fn is_chinese(c: char) -> bool {
    matches!(c, '\u{4e00}'..='\u{9fff}' | '\u{ff01}'..='\u{ff5e}' | '、' | '「' | '」')
}

/// All of them, with a name for messages.
fn all() -> impl Iterator<Item = (String, Word)> {
    let words = WORDS.iter().map(|(name, word)| (name.to_string(), *word));
    let phrases = PHRASES
        .iter()
        .map(|(name, _, word)| (name.to_string(), *word));
    let commands = commands::COMMANDS.iter().flat_map(|(list, commands)| {
        let name = move |(cmd, about): &(&str, Word)| (format!("{list} {cmd}"), *about);
        commands.iter().map(name)
    });
    words.chain(phrases).chain(commands)
}

#[test]
fn every_text_is_there_in_both_languages() {
    // They need no words.
    const PUNCTUATION: [&str; 4] = ["SEMICOLON", "COMMA", "with_detail", "with_remark"];
    let mut names = BTreeSet::new();
    for (name, word) in all() {
        assert!(names.insert(name.clone()), "{name} is there twice");
        assert!(
            !word.en.trim().is_empty() && !word.zh.trim().is_empty(),
            "{name}"
        );
        assert!(
            !word.en.contains(is_chinese),
            "{name} is not in English: {}",
            word.en
        );
        assert!(
            word.zh.contains(is_chinese),
            "{name} is not in Chinese: {}",
            word.zh
        );
        if !PUNCTUATION.contains(&&*name) {
            let has_letters = word.en.contains(|c: char| c.is_ascii_alphabetic());
            assert!(has_letters, "{name}: {}", word.en);
        }
    }
    assert!(names.len() > 200, "{}", names.len());
}

#[test]
fn both_languages_fill_in_the_same() {
    for (name, args, word) in PHRASES {
        for text in [word.en, word.zh] {
            let used: BTreeSet<_> = text
                .split('{')
                .skip(1)
                .map(|rest| rest.split('}').next().unwrap())
                .collect();
            assert_eq!(used, args.iter().copied().collect(), "{name}: {text}");
        }
    }
}

#[test]
fn a_text_follows_the_language_and_is_known_in_every_one() {
    let both = || {
        (
            DONE.to_string(),
            passed_on("Write", "lead", "fine"),
            format!("{:>12}", STOPPED),
        )
    };
    let (done, passed, padded) = with(Language::En, both);
    assert_eq!(done, "Done");
    assert_eq!(
        passed,
        "Write · passed on by “lead”, who gave the task and says: fine"
    );
    assert_eq!(padded, "     Stopped");
    let (done, passed, _) = with(Language::Zh, both);
    assert_eq!(done, "已完成");
    assert_eq!(passed, "Write · 派单的「lead」转来，它的判断：fine");
    assert!(AWAITS_INPUT.is("等待输入") && AWAITS_INPUT.is("Waiting for input"));
    assert!(!AWAITS_INPUT.is("Waiting for input?"));
}

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.is_dir() {
            if name != "tests" {
                sources(&path, out);
            }
        } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
            out.push(path);
        }
    }
}

/// The strings in it, without comments and whatever is only there for tests.
fn strings(tokens: TokenStream, out: &mut Vec<String>) {
    let mut tokens = tokens.into_iter().peekable();
    while let Some(token) = tokens.next() {
        match token {
            TokenTree::Literal(literal) => {
                let literal = literal.to_string();
                if !literal.starts_with('\'') && !literal.starts_with("b'") {
                    out.push(literal);
                }
            }
            TokenTree::Punct(punct) if punct.as_char() == '#' => {
                if let Some(TokenTree::Punct(_)) = tokens.peek() {
                    tokens.next();
                }
                let Some(TokenTree::Group(attribute)) = tokens.peek() else {
                    continue;
                };
                let attribute = attribute.stream().to_string().replace(' ', "");
                if ["cfg(test)", "test"].contains(&&*attribute) {
                    tokens.next();
                    // To the end of what follows.
                    for token in tokens.by_ref() {
                        let is_end = match &token {
                            TokenTree::Group(group) => group.delimiter() == Delimiter::Brace,
                            TokenTree::Punct(punct) => punct.as_char() == ';',
                            _ => false,
                        };
                        if is_end {
                            break;
                        }
                    }
                } else if attribute.starts_with("doc=") {
                    tokens.next();
                }
            }
            TokenTree::Group(group) => strings(group.stream(), out),
            _ => {}
        }
    }
}

/// Somebody who adds a text elsewhere would write it in one language only.
#[test]
fn no_text_in_chinese_is_anywhere_else() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = vec![];
    for entry in fs::read_dir(crates).unwrap() {
        let dir = entry.unwrap().path().join("src");
        if dir.is_dir() {
            sources(&dir, &mut files);
        }
    }
    assert!(files.len() > 100, "{}", files.len());
    let here = crates.join("axon-proto/src/words");
    let mut found = vec![];
    for file in files {
        if file.starts_with(&here) || file == here.with_extension("rs") {
            continue;
        }
        let mut texts = vec![];
        strings(
            fs::read_to_string(&file).unwrap().parse().unwrap(),
            &mut texts,
        );
        let chinese = texts.into_iter().filter(|text| text.contains(is_chinese));
        found.extend(chinese.map(|text| format!("{}: {text}", file.display())));
    }
    assert!(
        found.is_empty(),
        "put these into words.rs:\n{}",
        found.join("\n")
    );

    let mut texts = vec![];
    let code = r##"
        /// 注释
        fn a() { b!("一", '二', r"三"); } // 注释
        #[cfg(test)] mod tests { const C: &str = "四"; }
        #[test] fn g() { h!("六"); }
        #[cfg(test)] use d; #[allow(e)] const F: &str = "五";
    "##;
    strings(code.parse().unwrap(), &mut texts);
    assert_eq!(texts, ["\"一\"", "r\"三\"", "\"五\""], "the search works");
}
