use regex::Regex;
use std::sync::LazyLock;

// OSC titles/hyperlinks can themselves contain status text. Remove the entire
// payload as well as CSI sequences, including their C1 forms.
static ANSI: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:\x1b\]|\u009d)[^\x07\x1b\u009c]*(?:\x07|\x1b\\|\u009c)|(?:\x1b\[|\u009b)[0-?]*[ -/]*[@-~]").unwrap()
});

fn cursor_forward_spaces(seq: &str) -> Option<usize> {
    let body = seq
        .strip_prefix("\x1b[")
        .or_else(|| seq.strip_prefix('\u{9b}'))?
        .strip_suffix('C')?;
    if body.is_empty() {
        return Some(1);
    }
    body.parse::<usize>().ok().map(|n| n.clamp(1, 256))
}

pub fn strip_ansi(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut start = 0;
    for seq in ANSI.find_iter(raw) {
        out.push_str(&raw[start..seq.start()]);
        if let Some(spaces) = cursor_forward_spaces(seq.as_str()) {
            out.extend(std::iter::repeat_n(' ', spaces));
        }
        start = seq.end();
    }
    out.push_str(&raw[start..]);
    out
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Color {
    #[default]
    Other,
    Red,
    Green,
    Yellow,
}

impl Color {
    fn rgb([r, g, b]: [u8; 3]) -> Self {
        if g >= 110 && g.saturating_sub(r) >= 40 && g.saturating_sub(b) >= 20 {
            Self::Green
        } else if r >= 150 && r.saturating_sub(g) >= 55 && r.saturating_sub(b) >= 40 {
            Self::Red
        } else if r >= 160 && g >= 130 && b < 110 && r.abs_diff(g) < 70 {
            Self::Yellow
        } else {
            Self::Other
        }
    }

    fn indexed(code: u8) -> Self {
        match code {
            1 | 9 => Self::Red,
            2 | 10 => Self::Green,
            3 | 11 => Self::Yellow,
            16..=231 => {
                let n = code - 16;
                Self::rgb(
                    [n / 36, n / 6 % 6, n % 6].map(|i| [0, 95, 135, 175, 215, 255][i as usize]),
                )
            }
            _ => Self::Other,
        }
    }

    fn apply_sgr(&mut self, seq: &str) {
        let Some(body) = seq
            .strip_prefix("\x1b[")
            .or_else(|| seq.strip_prefix('\u{9b}'))
            .and_then(|s| s.strip_suffix('m'))
        else {
            return;
        };
        let mut codes = body
            .split(';')
            .map_while(|s| {
                if s.is_empty() {
                    Some(0)
                } else {
                    s.parse::<u8>().ok()
                }
            })
            .fuse();
        while let Some(code) = codes.next() {
            match code {
                0 | 39 => *self = Self::Other,
                30..=37 | 90..=97 => *self = Self::indexed(code % 10),
                // Consume background/underline arguments too. Their components
                // must never be interpreted as foreground SGR codes.
                38 | 48 | 58 => {
                    let color = match codes.next() {
                        Some(5) => codes.next().map(Self::indexed),
                        Some(2) => match [codes.next(), codes.next(), codes.next()] {
                            [Some(r), Some(g), Some(b)] => Some(Self::rgb([r, g, b])),
                            _ => None,
                        },
                        _ => return,
                    };
                    if code == 38 {
                        *self = color.unwrap_or_default();
                    }
                }
                _ => (),
            }
        }
    }
}

/// Colors are indexed by byte to match regex capture offsets even after a
/// multibyte divider, model name or progress bar.
pub(super) fn colored_text(raw: &str) -> (String, Vec<Color>) {
    let mut text = String::with_capacity(raw.len());
    let mut colors = Vec::with_capacity(raw.len());
    let mut current = Color::Other;
    let mut start = 0;
    for seq in ANSI.find_iter(raw) {
        text.push_str(&raw[start..seq.start()]);
        colors.resize(text.len(), current);
        if let Some(spaces) = cursor_forward_spaces(seq.as_str()) {
            text.extend(std::iter::repeat_n(' ', spaces));
            colors.resize(text.len(), Color::Other);
        } else {
            current.apply_sgr(seq.as_str());
        }
        start = seq.end();
    }
    text.push_str(&raw[start..]);
    colors.resize(text.len(), current);
    (text, colors)
}
