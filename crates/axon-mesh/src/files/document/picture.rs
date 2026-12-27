//! The pictures of a document. This is the one way to read something else than
//! Markdown, so it goes only as far as the document does: the file has to be
//! shown by the text of the document as it is now, by a relative path, and it
//! has to be a picture both by name and by content.
use std::{
    io::{self, Read},
    path::{Path, PathBuf},
    sync::LazyLock,
};

use anyhow::Result;
use axon_proto::v1::{ERR_MEDIA_NOT_FOUND, ERR_PAYLOAD_TOO_LARGE};
use axum::{
    http::header,
    response::{IntoResponse, Response},
};
use image::ImageFormat;
use percent_encoding::percent_decode_str;
use pulldown_cmark::{Event, Options, Parser, Tag};
use regex::Regex;

use super::{Opened, allowed, bad, content, error, open, parent, regular};

const MAX_SIZE: u64 = 10 << 20;
const NAMES: [&str; 6] = ["png", "jpg", "jpeg", "gif", "webp", "svg"];

pub(super) fn read(roots: &[PathBuf], document: &str, source: &str) -> Result<Response> {
    let (kind, bytes) = load(roots, document, source)?;
    Ok((
        [
            (header::CONTENT_TYPE, kind),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            // An SVG could run scripts if someone opened it as a page.
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; sandbox",
            ),
        ],
        bytes,
    )
        .into_response())
}

fn load(roots: &[PathBuf], document: &str, source: &str) -> Result<(&'static str, Vec<u8>)> {
    let Opened { path, file, .. } = open(roots, document)?;
    let text = String::from_utf8_lossy(&content(&file)?).into_owned();
    let source = decoded(source);
    if !shows(&text, &source) {
        return Err(bad("the document does not show this picture"));
    }
    let name = Path::new(source.split(['?', '#']).next().unwrap_or_default());
    if name.is_absolute() || !is_picture(name) || source.chars().any(char::is_control) {
        return Err(bad("not a picture below a relative path"));
    }
    let missing = || error(ERR_MEDIA_NOT_FOUND, "picture not found");
    let folder = path.parent().unwrap_or(Path::new("/"));
    let real = folder.join(name).canonicalize().map_err(|_| missing())?;
    if !allowed(roots, &real) {
        return Err(bad("outside workspace"));
    }
    // A link can lead to something else.
    if !is_picture(&real) {
        return Err(bad("not a picture"));
    }
    let failed = |e: io::Error| match e.kind() {
        io::ErrorKind::NotFound => missing(),
        _ => bad("cannot read this picture"),
    };
    let (dir, name) = parent(&real).map_err(failed)?;
    let file = regular(&dir, Path::new(&name)).map_err(failed)?;
    let mut bytes = Vec::new();
    file.take(MAX_SIZE + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_SIZE {
        return Err(error(ERR_PAYLOAD_TOO_LARGE, "picture exceeds 10 MiB"));
    }
    let kind = kind(&real, &bytes).ok_or_else(|| bad("not a picture"))?;
    Ok((kind, bytes))
}

fn extension(path: &Path) -> Option<String> {
    Some(path.extension()?.to_str()?.to_ascii_lowercase())
}

fn is_picture(path: &Path) -> bool {
    extension(path).is_some_and(|e| NAMES.contains(&e.as_str()))
}

fn kind(path: &Path, bytes: &[u8]) -> Option<&'static str> {
    if extension(path)? == "svg" {
        let text = std::str::from_utf8(bytes).ok()?;
        return text.contains("<svg").then_some("image/svg+xml");
    }
    match image::guess_format(bytes).ok()? {
        ImageFormat::Png => Some("image/png"),
        ImageFormat::Jpeg => Some("image/jpeg"),
        ImageFormat::Gif => Some("image/gif"),
        ImageFormat::WebP => Some("image/webp"),
        _ => None,
    }
}

fn decoded(source: &str) -> String {
    percent_decode_str(source).decode_utf8_lossy().into_owned()
}

/// Whether the text shows this picture, in Markdown or in HTML. A path that it
/// only mentions, or that stands in a code block, does not count.
fn shows(text: &str, source: &str) -> bool {
    // The viewer shows it as it is.
    static FRONT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\A---[ \t]*\r?\n(?s:.*?)\r?\n---[ \t]*(?:\r?\n|\z)").expect("valid pattern")
    });
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let text = &text[FRONT.find(text).map_or(0, |front| front.end())..];
    // A block of HTML comes line by line.
    let mut html = String::new();
    let options = Options::ENABLE_TABLES
        | Options::ENABLE_FOOTNOTES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS;
    for event in Parser::new_ext(text, options) {
        match event {
            Event::Html(part) | Event::InlineHtml(part) => html.push_str(&part),
            Event::Start(Tag::Image { dest_url, .. }) if decoded(&dest_url) == source => {
                return true;
            }
            // What comes later is no part of the same tag.
            _ if !html.ends_with('>') && !html.is_empty() => html.push('>'),
            _ => (),
        }
    }
    sources(&html).any(|value| decoded(&value) == source)
}

/// The sources of the `<img>` tags. Those in a comment, in an attribute or in
/// an element with nothing but text are none.
fn sources(html: &str) -> impl Iterator<Item = String> {
    static PARTS: LazyLock<Regex> = LazyLock::new(|| {
        let text = [
            "script", "style", "textarea", "title", "template", "noscript", "iframe",
        ]
        .map(|name| format!(r"<{name}\b.*?(?:</{name}\b|\z)"))
        .join("|");
        Regex::new(&format!(
            r#"(?is)<!--.*?(?:-->|\z)|{text}|<img(?P<img>[\s/](?:[^>"']|"[^"]*"|'[^']*')*)>|</?[a-z](?:[^>"']|"[^"]*"|'[^']*')*>"#
        ))
        .expect("valid pattern")
    });
    static ATTRIBUTES: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?s)([^\s=/"'>]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+)))?"#)
            .expect("valid pattern")
    });
    PARTS.captures_iter(html).filter_map(|part| {
        let mut attributes = ATTRIBUTES.captures_iter(part.name("img")?.as_str());
        let found = attributes.find(|a| a[1].eq_ignore_ascii_case("src"))?;
        let value = found.iter().skip(2).flatten().next()?;
        Some(value.as_str().replace("&amp;", "&"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n rest";

    #[test]
    fn finds_what_the_text_shows() {
        let text = "\
![a](one.png) ![b](<two 2.png> \"title\") ![c][ref] [link](link.png) mentioned.png

[ref]: img/%E5%9B%BE.png

| t |
|---|
| ![](cell.png) |

<p align=\"center\">
  <img
     width=\"3\" src='html.png'></p>

inline <img alt=x src=bare.png> `![](code.png)`

```
![](block.png) <img src=\"block2.png\">
```
";
        for shown in [
            "one.png",
            "two 2.png",
            "img/图.png",
            "cell.png",
            "html.png",
            "bare.png",
        ] {
            assert!(shows(text, shown), "{shown}");
        }
        for not in [
            "link.png",
            "mentioned.png",
            "code.png",
            "block.png",
            "block2.png",
            "ref",
            "",
        ] {
            assert!(!shows(text, not), "{not}");
        }
    }

    #[test]
    fn markup_that_shows_nothing_does_not_count() {
        for hidden in [
            "<!-- <img src=\"x.png\"> -->",
            "<!--\n\n<img src=\"x.png\">\n\n-->",
            "<!-- <img src=\"x.png\">",
            "<div title='<img src=\"x.png\">'>a</div>",
            "<textarea><img src=\"x.png\"></textarea>",
            "<style><img src=\"x.png\"></style>",
            "a <b><img</b> b <i src=\"x.png\"></i>",
            "<img data-src=\"x.png\">",
            "<img alt=\"src=x.png\">",
            "<image src=\"x.png\">",
            "---\na: ![](x.png)\n---\n\ntext",
        ] {
            assert!(!shows(hidden, "x.png"), "{hidden}");
        }
        for shown in [
            "<!-- c --><img src=\"x.png\">",
            "<div title='a>b'><img\n alt='>' SRC = x.png></div>",
            "<p><img/src='x.png'/></p>",
            "---\na: b\n---\n![](x.png)",
            "text\n\n---\n\n![](x.png)\n\n---\n",
        ] {
            assert!(shows(shown, "x.png"), "{shown}");
        }
    }

    #[test]
    fn reads_only_pictures_that_the_document_shows() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        std::fs::create_dir(at("docs")).unwrap();
        std::fs::create_dir(at("out")).unwrap();
        for (name, bytes) in [
            ("docs/a.png", PNG),
            ("shot.png", PNG),
            ("docs/unused.png", PNG),
            ("docs/fake.png", b"secret".as_slice()),
            ("docs/draw.svg", b"<?xml?><svg/>"),
            ("docs/key.pem", b"secret"),
            ("out/far.png", PNG),
        ] {
            std::fs::write(at(name), bytes).unwrap();
        }
        symlink("key.pem", at("docs/link.png")).unwrap();
        symlink(at("out/far.png"), at("docs/far.png")).unwrap();
        let absolute = at("docs/a.png").to_str().unwrap().to_owned();
        let doc = at("docs/plan.md");
        let shown = "a.png ../shot.png fake.png draw.svg key.pem link.png far.png none.png";
        let mut text = format!("![]({absolute})\n");
        for name in shown.split(' ') {
            text += &format!("![]({name})\n");
        }
        std::fs::write(&doc, text).unwrap();
        let get = |roots: &[PathBuf], source: &str| {
            load(roots, doc.to_str().unwrap(), source).map(|(kind, _)| kind)
        };
        assert_eq!(get(&[], "a.png").unwrap(), "image/png");
        assert_eq!(get(&[], "%61.png").unwrap(), "image/png");
        assert_eq!(get(&[], "../shot.png").unwrap(), "image/png");
        assert_eq!(get(&[], "draw.svg").unwrap(), "image/svg+xml");
        for (source, reason) in [
            ("unused.png", "the document does not show this picture"),
            ("fake.png", "not a picture"),
            ("link.png", "not a picture"),
            ("key.pem", "not a picture below a relative path"),
            (&absolute, "not a picture below a relative path"),
            ("none.png", "picture not found"),
        ] {
            assert_eq!(
                get(&[], source).unwrap_err().to_string(),
                reason,
                "{source}"
            );
        }
        let roots = [at("docs")];
        assert!(get(&roots, "a.png").is_ok());
        for source in ["../shot.png", "far.png"] {
            let error = get(&roots, source).unwrap_err().to_string();
            assert_eq!(error, "outside workspace", "{source}");
        }
        std::fs::write(
            at("docs/a.png"),
            [PNG, &vec![0; MAX_SIZE as usize]].concat(),
        )
        .unwrap();
        let error = get(&[], "a.png").unwrap_err().to_string();
        assert_eq!(error, "picture exceeds 10 MiB");
    }
}
