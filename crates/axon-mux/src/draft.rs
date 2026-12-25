//! Follows the keys sent to an agent to know whether its input box still holds
//! text that was not submitted. No agent reports this. When a key makes the
//! content uncertain (history, completion, cursor movement), the box counts as
//! filled until the next submit: a late message is better than one glued to a
//! half-written prompt.

const MAX_PENDING: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DraftTracker {
    /// Characters in the box, or None when it holds an unknown amount.
    typed: Option<usize>,
    /// Esc was the last thing that happened to an empty box. Agents may put
    /// the interrupted prompt back into it.
    escaped: bool,
    /// The text in the box starts with a slash.
    command: bool,
    /// A menu may have the keyboard: the last submit was or may have been a
    /// command, and no agent reports that a command opened a menu. Text sent
    /// now could end up in it.
    menu: bool,
    after_backslash: bool,
    in_paste: bool,
    /// An escape sequence that continues in the next chunk.
    pending: Vec<u8>,
}

impl Default for DraftTracker {
    fn default() -> Self {
        Self {
            typed: Some(0),
            escaped: false,
            command: false,
            menu: false,
            after_backslash: false,
            in_paste: false,
            pending: Vec::new(),
        }
    }
}

enum Escape<'a> {
    /// The Esc key itself.
    Key,
    /// Alt together with a key.
    Alt(u8),
    /// Cursor and function keys (`ESC O x`).
    Ss3(u8),
    Csi(&'a [u8], u8),
    /// A mouse report or a terminal reply.
    Other,
}

/// Split one escape sequence off `bytes`, which starts with ESC.
/// None means that the rest is still missing.
fn escape(bytes: &[u8]) -> Option<(Escape<'_>, usize)> {
    match bytes.get(1) {
        // Clients send a key in one piece, so a lone ESC is the Esc key.
        None | Some(0x1b) => Some((Escape::Key, 1)),
        Some(b'[') => {
            let end = 2 + bytes[2..].iter().position(|b| (0x40..=0x7e).contains(b))?;
            let (params, last) = (&bytes[2..end], bytes[end]);
            if params.is_empty() && last == b'M' {
                // X10 mouse report: three raw bytes follow.
                return (bytes.len() >= end + 4).then_some((Escape::Other, end + 4));
            }
            Some((Escape::Csi(params, last), end + 1))
        }
        Some(b'O') => bytes.get(2).map(|&b| (Escape::Ss3(b), 3)),
        // OSC, DCS and APC end with BEL or ST.
        Some(b']' | b'P' | b'_') => {
            let body = &bytes[2..];
            let end = body.iter().enumerate().find_map(|(i, &b)| match b {
                0x07 => Some(i + 1),
                0x1b if body.get(i + 1) == Some(&b'\\') => Some(i + 2),
                _ => None,
            })?;
            Some((Escape::Other, 2 + end))
        }
        Some(&b) => Some((Escape::Alt(b), 2)),
    }
}

impl DraftTracker {
    /// Continue after a restart, when only these two facts are left.
    pub fn restored(has_text: bool, escaped: bool) -> Self {
        Self {
            typed: (!has_text).then_some(0),
            escaped,
            ..Self::default()
        }
    }

    /// Whether the box may hold text that was not submitted, or a menu may
    /// cover it.
    pub fn has_text(&self) -> bool {
        self.typed != Some(0) || self.menu
    }

    /// The agent reported a new turn, a new session or the end of a command.
    /// Whatever was submitted last left no menu open.
    pub fn reported(&mut self) {
        self.menu = false;
    }

    /// Whether Esc was pressed after the last submit, with nothing typed since.
    pub fn escaped(&self) -> bool {
        self.escaped
    }

    pub fn feed(&mut self, bytes: &[u8]) {
        let mut joined = std::mem::take(&mut self.pending);
        joined.extend_from_slice(bytes);
        let mut rest = joined.as_slice();
        while let Some(&b) = rest.first() {
            if b != 0x1b {
                self.byte(b);
                rest = &rest[1..];
                continue;
            }
            let Some((seq, len)) = escape(rest) else {
                if rest.len() > MAX_PENDING {
                    self.typed = None;
                } else {
                    self.pending = rest.to_vec();
                }
                return;
            };
            self.escape(seq);
            rest = &rest[len..];
        }
    }

    fn add(&mut self) {
        self.typed = self.typed.map(|n| n + 1);
        self.escaped = false;
        self.after_backslash = false;
    }

    fn clear(&mut self) {
        self.typed = Some(0);
        self.escaped = false;
        self.command = false;
        self.menu = false;
        self.after_backslash = false;
    }

    fn enter(&mut self) {
        if self.after_backslash {
            // A backslash before Enter starts a new line.
            self.add();
        } else if self.escaped {
            // Confirms a menu that Esc opened, such as going back to an
            // earlier prompt, which then lands in the box.
            self.typed = None;
            self.escaped = false;
        } else {
            let unsure = self.menu || self.command || self.typed.is_none();
            self.clear();
            self.menu = unsure;
        }
    }

    fn esc(&mut self) {
        if self.menu {
            self.clear();
        } else if self.escaped {
            // A second Esc opens the list of earlier prompts.
            self.escaped = false;
            self.menu = true;
        } else {
            self.escaped = self.typed == Some(0);
        }
    }

    fn backspace(&mut self) {
        self.typed = self.typed.map(|n| n.saturating_sub(1));
        self.command &= self.typed != Some(0);
        self.after_backslash = false;
    }

    fn byte(&mut self, b: u8) {
        self.command |= b == b'/' && self.typed == Some(0);
        if self.in_paste {
            if !(0x80..0xc0).contains(&b) {
                self.add();
            }
            return;
        }
        match b {
            b'\r' => self.enter(),
            b'\n' => self.add(),
            0x03 => self.clear(),
            0x08 | 0x7f => self.backspace(),
            // Tab accepts a suggestion, Ctrl+P recalls, Ctrl+Y inserts.
            b'\t' | 0x10 | 0x19 => self.typed = None,
            // Ctrl+O shows the transcript instead of the box, or hides it.
            0x0f => self.menu = !self.menu,
            // Ctrl+R searches the history, Ctrl+G opens an editor.
            0x07 | 0x12 => self.typed = None,
            // Ctrl+A and Ctrl+B move the cursor.
            0x01 | 0x02 => self.moved(),
            0x00..=0x1f => {}
            // The rest of a multi-byte character.
            0x80..=0xbf => {}
            _ => {
                self.add();
                self.after_backslash = b == b'\\';
            }
        }
    }

    /// Backspace no longer removes what was typed last.
    fn moved(&mut self) {
        if self.typed != Some(0) {
            self.typed = None;
        }
        self.after_backslash = false;
    }

    fn arrow(&mut self, last: u8) {
        match last {
            // Up recalls an earlier prompt, Right accepts a suggestion.
            b'A' | b'C' => {
                self.typed = None;
                self.after_backslash = false;
            }
            b'D' | b'H' => self.moved(),
            _ => {}
        }
    }

    fn escape(&mut self, seq: Escape<'_>) {
        match seq {
            Escape::Csi(b"200", b'~') => self.in_paste = true,
            Escape::Csi(b"201", b'~') => self.in_paste = false,
            _ if self.in_paste => {}
            Escape::Key => self.esc(),
            Escape::Alt(b'\r' | b'\n') => self.add(),
            Escape::Alt(b'b' | b'B') => self.moved(),
            Escape::Alt(_) | Escape::Other => {}
            Escape::Ss3(last) => self.arrow(last),
            Escape::Csi(params, b'u') => self.kitty(params),
            Escape::Csi(params, b'~') => {
                let mut parts = params.split(|&b| b == b';');
                match parts.next() {
                    // xterm modifyOtherKeys: 27;modifiers;code
                    Some(b"27") => {
                        let mods = parts.next().and_then(number).unwrap_or(1);
                        if let Some(code) = parts.next().and_then(number) {
                            self.key(code, mods);
                        }
                    }
                    Some(b"1" | b"7") => self.moved(),
                    _ => {}
                }
            }
            Escape::Csi(params, last) => {
                // Key releases (`1;1:3A`) are no key presses.
                if !params.ends_with(b":3") {
                    self.arrow(last);
                }
            }
        }
    }

    /// `code[:alternates];modifiers[:event];text`
    fn kitty(&mut self, params: &[u8]) {
        let mut parts = params.split(|&b| b == b';');
        let code = parts
            .next()
            .and_then(|p| p.split(|&b| b == b':').next())
            .and_then(number);
        let mut mods = parts.next().unwrap_or(b"1").split(|&b| b == b':');
        let modifiers = mods.next().and_then(number).unwrap_or(1);
        if mods.next() == Some(b"3") {
            return;
        }
        if let Some(code) = code {
            self.key(code, modifiers);
        }
    }

    fn key(&mut self, code: u32, modifiers: u32) {
        // Caps Lock and Num Lock do not change what a key does.
        let mods = modifiers.saturating_sub(1) & 0x3f;
        let (shift, ctrl) = (1, 4);
        match code {
            13 if mods == 0 => self.enter(),
            13 => self.add(),
            27 => self.escape(Escape::Key),
            8 | 127 => self.backspace(),
            9 if mods == shift => {}
            9 => self.typed = None,
            // Keys without text, such as a modifier on its own.
            0xe000..=0xf8ff => {}
            _ if mods == ctrl && (0x40..0x80).contains(&code) => self.byte(code as u8 & 0x1f),
            _ if mods & !shift != 0 => {}
            _ => {
                self.command |= code == u32::from(b'/') && self.typed == Some(0);
                self.add();
                self.after_backslash = code == u32::from(b'\\');
            }
        }
    }
}

fn number(digits: &[u8]) -> Option<u32> {
    std::str::from_utf8(digits).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::DraftTracker;

    fn has_text(chunks: &[&str]) -> bool {
        let mut t = DraftTracker::default();
        for c in chunks {
            t.feed(c.as_bytes());
        }
        t.has_text()
    }

    #[test]
    fn empty_after_submit_clear_or_deleting_everything() {
        for keys in [
            &[][..],
            &["hello", "\r"],
            &["你好", "\r"],
            &["hello", "\x03"],
            &["ab", "\x7f", "\x7f"],
            &["你好", "\x7f\x7f"],
            &["\x1b[200~line one\rline two\x1b[201~", "\r"],
            &["a\x1b[13u"],
            &["a", "\x1b[99;5u"],
            &["\x1b[97u", "\x1b[127u"],
            // Not a command.
            &["a/b", "\r"],
            &["/", "\x7f", "a\r"],
            // The menu of a command was closed.
            &["/cost", "\r", "\x1b"],
            &["/config", "\r", "search", "\x1b[27u"],
            &["\x0f", "\x0f"],
        ] {
            assert!(!has_text(keys), "{keys:?}");
        }
    }

    #[test]
    fn filled_while_typing_or_when_unsure() {
        for keys in [
            &["a"][..],
            &["你"],
            &["hello", "\r", "next"],
            &["\x1b[200~pasted\r\x1b[201~"],
            &["\x1b[97u"],
            &["\x1b[27;1;97~"],
            // New lines are no submit.
            &["a\\", "\r"],
            &["a", "\x1b\r"],
            &["a", "\n"],
            &["a", "\x1b[13;2u"],
            &["a", "\x1b[27;2;13~"],
            // History, completion and a suggestion.
            &["\x1b[A"],
            &["\x1bOA"],
            &["\x10"],
            &["\t"],
            &["\x1b[C"],
            // Backspace at the start of the line deletes nothing.
            &["ab", "\x1b[D\x1b[D", "\x7f\x7f"],
            &["ab", "\x01", "\x7f\x7f"],
            // A command may open a menu, and Enter need not close it.
            &["/cost", "\r"],
            &["\x1b[47u", "cost", "\r"],
            &["\x1b[200~/config\x1b[201~", "\r", "\r"],
            // Recalled or completed: this may be a command, too.
            &["\x1b[A", "\r"],
            &["\t", "\r"],
            &["\x12", "\r"],
            &["\x0f"],
            &["\x1b", "\x1b"],
            // Going back to an earlier prompt puts it into the box.
            &["go\r", "\x1b", "\x1b", "\r"],
        ] {
            assert!(has_text(keys), "{keys:?}");
        }
    }

    #[test]
    fn reports_and_keys_without_text_change_nothing() {
        for keys in [
            "\x1b[I",
            "\x1b[O",
            "\x1b[<64;10;20M",
            "\x1b[<0;1;1m",
            "\x1b[M abc"[..6].as_ref(),
            "\x1b[1;2R",
            "\x1b[?62;22c",
            "\x1b]11;rgb:aa/bb/cc\x07",
            "\x1b]11;rgb:aa/bb/cc\x1b\\",
            "\x1b[Z",
            "\x1b[9;2u",
            "\x1b[5~",
            "\x1b[97;1:3u",
            "\x1b[1;1:3A",
            "\x1b[57441;2u",
            "\x1b[107;9u",
            "\x0c",
            "\x1b",
        ] {
            assert!(!has_text(&[keys]), "{keys:?}");
            assert!(has_text(&["draft", keys]), "{keys:?}");
        }
    }

    #[test]
    fn sequences_may_be_split_between_chunks() {
        assert!(!has_text(&["\x1b[<64;1", "0;20M"]));
        assert!(!has_text(&["\x1b[200", "~a\r", "b\x1b[20", "1~", "\r"]));
        assert!(has_text(&["\x1b[200~a", "\r"]));
        assert!(!has_text(&["\x1b]11;rgb:aa", "/bb/cc\x1b\\"]));
    }

    #[test]
    fn a_report_ends_a_menu_but_not_a_draft() {
        for (keys, left) in [
            ("/compact\r", false),
            ("\x1b[A\r", false),
            ("/compact\rnext", true),
            ("draft", true),
        ] {
            let mut t = DraftTracker::default();
            t.feed(keys.as_bytes());
            assert!(t.has_text(), "{keys:?}");
            t.reported();
            assert_eq!(t.has_text(), left, "{keys:?}");
        }
    }

    #[test]
    fn remembers_esc_until_something_is_typed_or_submitted() {
        let mut t = DraftTracker::default();
        t.feed(b"go\r\x1b");
        assert!(t.escaped() && !t.has_text());
        t.feed(b"x");
        assert!(!t.escaped());
        t.feed(b"\x1b");
        assert!(!t.escaped() && t.has_text());
        t.feed(b"\r\x1b[27u");
        assert!(t.escaped());
        t.feed(b"\x03");
        assert!(!t.escaped());
    }
}
