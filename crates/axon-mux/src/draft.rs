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
    /// If that is unknown: how many characters are there in any case.
    at_least: usize,
    /// The cursor was moved, so there may be text behind it.
    cursor_moved: bool,
    /// How many of those typed are white space at the start.
    blanks: usize,
    /// Esc was the last thing that happened to an empty box. Agents may put
    /// the interrupted prompt back into it.
    escaped: bool,
    /// The text in the box starts with a slash.
    command: bool,
    /// A menu may have the keyboard: the last submit was or may have been a
    /// command, and no agent reports that a command opened a menu. Text sent
    /// now could end up in it.
    menu: bool,
    /// Ctrl+O shows the transcript in place of the box.
    transcript: bool,
    /// The agent works, so Esc stops it instead of opening a list.
    turn: bool,
    after_backslash: bool,
    /// The text has more than one line.
    lines: bool,
    in_paste: bool,
    /// How often the box was sent.
    submits: u32,
    exits: u32,
    free_escs: u32,
    /// How often something was done that may change what the agent does by itself.
    mode_keys: u32,
    /// The text may be an earlier one, and so a command.
    recalled: bool,
    /// An escape sequence that continues in the next chunk.
    pending: Vec<u8>,
}

impl Default for DraftTracker {
    fn default() -> Self {
        Self {
            typed: Some(0),
            at_least: 0,
            cursor_moved: false,
            blanks: 0,
            escaped: false,
            command: false,
            menu: false,
            transcript: false,
            turn: false,
            after_backslash: false,
            lines: false,
            in_paste: false,
            submits: 0,
            exits: 0,
            free_escs: 0,
            mode_keys: 0,
            recalled: false,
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
        self.holds_text() || self.is_covered()
    }

    /// Only the text, whatever covers it.
    pub fn holds_text(&self) -> bool {
        self.typed != Some(0)
    }

    /// Whether something may cover the box.
    pub fn is_covered(&self) -> bool {
        self.menu || self.transcript
    }

    /// Nothing was typed, and no key or paste is incomplete.
    pub fn is_clean(&self) -> bool {
        !self.holds_text() && self.is_between_keys()
    }

    /// Something may have been typed that was not seen here. What was typed
    /// before is still there.
    pub fn unsure(&mut self) {
        self.at_least = self.typed.unwrap_or(self.at_least);
        self.typed = None;
    }

    /// Whether the box may be empty, or hold white space only, as far as the
    /// keys tell.
    pub fn may_be_empty(&self) -> bool {
        match self.typed {
            Some(n) => n == self.blanks,
            None => self.at_least == 0,
        }
    }

    /// Whether a menu may have the keyboard.
    pub fn has_menu(&self) -> bool {
        self.menu
    }

    pub fn submits(&self) -> u32 {
        self.submits
    }

    /// How often Esc or Ctrl+C was pressed, which close a menu.
    pub fn exits(&self) -> u32 {
        self.exits
    }

    /// How often Esc was pressed with nothing open that it would close.
    pub fn free_escs(&self) -> u32 {
        self.free_escs
    }

    /// How often Shift+Tab was pressed, or Alt with a sign, or Enter for what may be a
    /// command or a choice in its menu.
    pub fn mode_keys(&self) -> u32 {
        self.mode_keys
    }

    pub fn during_turn(&mut self, turn: bool) {
        self.turn = turn;
    }

    /// The last Esc has had its effect.
    pub fn forget_esc(&mut self) {
        self.escaped = false;
    }

    /// The agent reported a new turn, a new session or the end of a command.
    /// Whatever was submitted last left no menu open.
    pub fn reported(&mut self) {
        self.menu = false;
    }

    /// The user has sent a prompt, so nothing can cover the box. Some agents
    /// also use Ctrl+O for something else.
    pub fn prompted(&mut self) {
        self.menu = false;
        self.transcript = false;
    }

    /// The agent has got all that was in the box, so nothing covers it either.
    pub fn emptied(&mut self) {
        self.clear();
        self.transcript = false;
    }

    /// Whether whatever follows belongs to a prompt, even if it looks like a
    /// command. White space alone may not count.
    pub fn starts_a_prompt(&self) -> bool {
        !self.command && self.typed.is_some_and(|n| n > self.blanks)
    }

    /// No key or paste is incomplete.
    pub fn is_between_keys(&self) -> bool {
        !self.in_paste && self.pending.is_empty()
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
                    self.unsure();
                } else {
                    self.pending = rest.to_vec();
                }
                return;
            };
            self.escape(seq);
            rest = &rest[len..];
        }
    }

    fn add(&mut self, is_blank: bool) {
        if is_blank && self.typed == Some(self.blanks) {
            self.blanks += 1;
        }
        self.typed = self.typed.map(|n| n + 1);
        self.at_least += 1;
        self.escaped = false;
        self.after_backslash = false;
    }

    fn clear(&mut self) {
        self.typed = Some(0);
        self.at_least = 0;
        self.cursor_moved = false;
        self.blanks = 0;
        self.escaped = false;
        self.command = false;
        self.recalled = false;
        self.menu = false;
        self.lines = false;
        self.after_backslash = false;
    }

    fn enter(&mut self) {
        if self.transcript {
            return;
        }
        if self.after_backslash {
            // A backslash before Enter starts a new line.
            self.new_line();
        } else {
            let unsure = self.menu || self.command || self.typed.is_none();
            if self.menu || self.command || self.recalled {
                self.mode_key();
            }
            self.clear();
            self.menu = unsure;
            self.submits = self.submits.wrapping_add(1);
        }
    }

    fn esc(&mut self) {
        self.exits = self.exits.wrapping_add(1);
        if self.transcript {
            self.transcript = false;
            return;
        }
        if self.menu {
            // Text typed since then may be in the box or in the menu.
            self.menu = false;
            return;
        }
        self.free_escs = self.free_escs.wrapping_add(1);
        if self.escaped && !self.turn {
            // A second Esc opens the list of earlier prompts.
            self.escaped = false;
            self.menu = true;
        } else {
            self.escaped = self.typed == Some(0);
        }
    }

    fn new_line(&mut self) {
        self.add(true);
        self.lines = true;
    }

    /// Nobody can tell how much is left.
    fn delete_some(&mut self) {
        if self.typed != Some(0) {
            self.typed = None;
        }
        self.at_least = 0;
        self.after_backslash = false;
    }

    /// Ctrl+U deletes up to the start of the line, and leaves other lines.
    fn delete_line(&mut self) {
        if !self.lines {
            self.at_least = 0;
        }
        if self.typed.is_some() && !self.lines {
            self.typed = Some(0);
            self.blanks = 0;
            self.command = false;
        }
        self.after_backslash = false;
    }

    fn backspace(&mut self) {
        self.typed = self.typed.map(|n| n.saturating_sub(1));
        self.at_least = self.at_least.saturating_sub(1);
        self.blanks = self.blanks.min(self.typed.unwrap_or(0));
        self.command &= self.typed != Some(0);
        self.after_backslash = false;
    }

    fn byte(&mut self, b: u8) {
        self.command |= b == b'/' && self.typed == Some(0);
        self.slash(b.into());
        if self.in_paste {
            if matches!(b, b'\r' | b'\n') {
                self.new_line();
            } else if !(0x80..0xc0).contains(&b) {
                self.add(b == b' ' || b == b'\t');
            }
            return;
        }
        match b {
            b'\r' => self.enter(),
            b'\n' => self.new_line(),
            0x03 => {
                self.exits = self.exits.wrapping_add(1);
                self.clear();
                self.transcript = false;
            }
            0x15 => self.delete_line(),
            0x08 | 0x7f => self.backspace(),
            // Tab accepts a suggestion, which completes what is there.
            b'\t' if self.typed != Some(0) => self.unsure(),
            // Ctrl+P recalls, Ctrl+Y inserts.
            b'\t' | 0x10 | 0x19 => self.recall(),
            // Ctrl+O shows the transcript instead of the box, or hides it.
            0x0f => self.transcript = !self.transcript,
            // Ctrl+R searches the history, Ctrl+G opens an editor.
            0x07 | 0x12 => self.recall(),
            // Ctrl+W deletes a word.
            0x17 => self.delete_some(),
            // Ctrl+K deletes what is behind the cursor.
            0x0b => self.delete_behind(false),
            // Ctrl+E moves the cursor to the end.
            0x05 => self.cursor_moved = false,
            // Ctrl+A and Ctrl+B move the cursor.
            0x01 | 0x02 => self.moved(),
            0x00..=0x1f => {}
            // The rest of a multi-byte character.
            0x80..=0xbf => {}
            _ => {
                self.add(b == b' ');
                self.after_backslash = b == b'\\';
            }
        }
    }

    /// Backspace no longer removes what was typed last.
    fn moved(&mut self) {
        if self.typed != Some(0) {
            self.unsure();
            self.cursor_moved = true;
        }
        self.after_backslash = false;
    }

    /// Delete takes one character at most, and more with Ctrl or Alt.
    fn delete_behind(&mut self, is_one: bool) {
        match (self.cursor_moved, is_one) {
            // There is nothing behind the cursor.
            (false, _) => {}
            (true, true) => self.at_least = self.at_least.saturating_sub(1),
            (true, false) => self.delete_some(),
        }
    }

    fn arrow(&mut self, last: u8) {
        match last {
            // Up recalls an earlier prompt, Right accepts a suggestion.
            b'A' | b'C' => {
                if last == b'A' || self.typed == Some(0) {
                    self.recalled = true;
                }
                self.unsure();
                self.after_backslash = false;
            }
            b'D' | b'H' => self.moved(),
            b'F' => self.cursor_moved = false,
            _ => {}
        }
    }

    fn escape(&mut self, seq: Escape<'_>) {
        match seq {
            Escape::Csi(b"200", b'~') => self.in_paste = true,
            Escape::Csi(b"201", b'~') => self.in_paste = false,
            // Not in a paste either. That may have lost its end.
            Escape::Csi(_, b'Z') => self.mode_key(),
            _ if self.in_paste => {}
            Escape::Key => self.esc(),
            Escape::Alt(b'\r' | b'\n') => self.new_line(),
            Escape::Alt(b'b' | b'B') => self.moved(),
            Escape::Alt(0x08 | 0x7f) => self.delete_some(),
            Escape::Alt(b) if b.is_ascii_punctuation() => self.mode_key(),
            Escape::Alt(_) | Escape::Other => {}
            Escape::Ss3(last) => self.arrow(last),
            Escape::Csi(params, b'u') => self.kitty(params),
            Escape::Csi(params, b'~') if released(params) => {}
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
                    Some(b"4" | b"8") => self.cursor_moved = false,
                    Some(b"3") => {
                        let modifiers = parts.next().and_then(|p| p.split(|&b| b == b':').next());
                        // Shift, Caps Lock and Num Lock change nothing.
                        let mods = modifiers.and_then(number).unwrap_or(1).saturating_sub(1);
                        self.delete_behind(mods & 0x3e == 0);
                    }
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

    /// It may stand at the front, although nobody can tell how much is there.
    fn slash(&mut self, code: u32) {
        let may_be_first = self.at_least == 0 || self.cursor_moved;
        self.recalled |= code == u32::from(b'/') && may_be_first;
    }

    fn recall(&mut self) {
        self.recalled = true;
        self.unsure();
    }

    fn mode_key(&mut self) {
        self.mode_keys = self.mode_keys.wrapping_add(1);
    }

    fn key(&mut self, code: u32, modifiers: u32) {
        let code = keypad(code);
        // Caps Lock and Num Lock do not change what a key does.
        let mods = modifiers.saturating_sub(1) & 0x3f;
        let (shift, ctrl) = (1, 4);
        match code {
            13 if mods == 0 => self.enter(),
            13 => self.new_line(),
            27 => self.escape(Escape::Key),
            // With Alt or Ctrl it deletes a word.
            8 | 127 if mods & !shift != 0 => self.delete_some(),
            8 | 127 => self.backspace(),
            9 if mods == shift => self.mode_key(),
            9 => self.unsure(),
            // Keys without text, such as a modifier on its own.
            0xe000..=0xf8ff => {}
            _ if mods == ctrl && (0x40..0x80).contains(&code) => self.byte(code as u8 & 0x1f),
            _ if mods & !shift != 0 => {
                let is_sign = char::from_u32(code).is_some_and(|c| c.is_ascii_punctuation());
                if is_sign {
                    self.mode_key();
                }
            }
            _ => {
                self.command |= code == u32::from(b'/') && self.typed == Some(0);
                self.slash(code);
                self.add(code == u32::from(b' '));
                self.after_backslash = code == u32::from(b'\\');
            }
        }
    }
}

/// The kitty protocol has codes of their own for the keys of the keypad.
fn keypad(code: u32) -> u32 {
    match code {
        57399..=57408 => code - 57399 + u32::from(b'0'),
        57409 => u32::from(b'.'),
        57410 => u32::from(b'/'),
        57411 => u32::from(b'*'),
        57412 => u32::from(b'-'),
        57413 => u32::from(b'+'),
        57414 => 13,
        _ => code,
    }
}

/// Whether the Esc key itself is among these keys.
pub fn has_esc(bytes: &[u8]) -> bool {
    let mut rest = bytes;
    while let Some(at) = rest.iter().position(|&b| b == 0x1b) {
        rest = &rest[at..];
        let Some((seq, len)) = escape(rest) else {
            return false;
        };
        let first = |params: &[u8], n: usize| {
            let part = params.split(|&b| b == b';').nth(n)?;
            number(part.split(|&b| b == b':').next()?)
        };
        let is_esc = match seq {
            Escape::Key => true,
            Escape::Csi(params, b'u') => first(params, 0) == Some(27) && !released(params),
            Escape::Csi(params, b'~') => {
                first(params, 0) == Some(27) && first(params, 2) == Some(27)
            }
            _ => false,
        };
        if is_esc {
            return true;
        }
        rest = &rest[len..];
    }
    false
}

/// What keys do in a dialog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MenuKey {
    Enter,
    /// `1` to `9`, which take that choice at once.
    Number(u8),
    /// `n`, which refuses a request where the agent knows that key.
    No,
    /// Any other key that moves or answers, but writes nothing.
    Other,
}

/// The keys in `bytes` if all of them are keys that a dialog takes. None if
/// something else is among them.
pub fn menu_keys(bytes: &[u8]) -> Option<Vec<MenuKey>> {
    let plain = |code: u32| match code {
        13 => Some(MenuKey::Enter),
        n @ 0x31..=0x39 => Some(MenuKey::Number(n as u8 - b'0')),
        0x6e => Some(MenuKey::No),
        0x30 | 0x20 | 0x09 | 0x79 => Some(MenuKey::Other),
        _ => None,
    };
    let mut keys = Vec::new();
    let mut rest = bytes;
    while let Some(&b) = rest.first() {
        if b != 0x1b {
            keys.push(plain(b.into())?);
            rest = &rest[1..];
            continue;
        }
        let (seq, len) = escape(rest)?;
        rest = &rest[len..];
        match seq {
            Escape::Csi(params, _) if released(params) => {}
            // xterm modifyOtherKeys, without a modifier
            Escape::Csi(params, b'~') if params.starts_with(b"27;1;") => {
                keys.push(plain(number(&params[5..])?)?);
            }
            Escape::Csi(params, b'u') => {
                let code = params
                    .split(|b| matches!(b, b';' | b':'))
                    .next()
                    .and_then(number)?;
                let modifiers = params
                    .split(|&b| b == b';')
                    .nth(1)
                    .and_then(|p| p.split(|&b| b == b':').next())
                    .and_then(number)
                    .unwrap_or(1);
                // Caps Lock and Num Lock do not change what a key does.
                if modifiers.saturating_sub(1) & 0x3f != 0 {
                    return None;
                }
                keys.push(plain(keypad(code))?);
            }
            Escape::Csi(_, b'A'..=b'D' | b'Z') | Escape::Ss3(b'A'..=b'D') => {
                keys.push(MenuKey::Other)
            }
            _ => return None,
        }
    }
    (!keys.is_empty()).then_some(keys)
}

fn released(params: &[u8]) -> bool {
    params
        .split(|&b| b == b';')
        .nth(1)
        .is_some_and(|p| p.ends_with(b":3"))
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
    fn a_command_behind_words_belongs_to_a_prompt() {
        for (keys, is_prompt) in [
            ("", false),
            ("explain ", true),
            ("  x", true),
            ("\x1b[200~ a\x1b[201~", true),
            ("\x1b[120u", true),
            // White space may not count, and nobody knows what else is there.
            ("  ", false),
            ("\x1b[200~ \n\x1b[201~", false),
            ("\x1b[32u", false),
            (" x\x7f", false),
            ("x\x7f\x7f ", false),
            ("/clear ", false),
            ("x\x1b[A", false),
            ("x\r", false),
        ] {
            let mut t = DraftTracker::default();
            t.feed(keys.as_bytes());
            assert_eq!(t.starts_a_prompt(), is_prompt, "{keys:?}");
        }
    }

    #[test]
    fn text_that_is_there_in_any_case() {
        for (keys, may_be_empty) in [
            ("", true),
            ("  ", true),
            ("half", false),
            ("/model", false),
            // These may put something there, but take nothing away.
            ("\x1b[A", true),
            ("\x1b[C", true),
            ("\t", true),
            ("half\x1b[A", false),
            ("half\x1b[D", false),
            ("half\t", false),
            ("\x1b[Ax", false),
            ("\x1b[Axy\x7f", false),
            ("\x1b[Ax\x7f", true),
            ("\x1b[Ax\r", true),
            // These delete an unknown amount.
            ("half\x17", true),
            ("half\x1b\x7f", true),
            ("half\x1b[127;3u", true),
            ("half\x1b[127;5u", true),
            ("half\x1b[119;5u", true),
            ("half\x1b[D\x0b", true),
            ("half\x1b[D\x1b[3;3~", true),
            ("half\x1b[D\x1b[3;5~", true),
            ("half\x1b[D\x15", true),
            ("half\x17x", false),
            // Nothing is behind the cursor, whatever else is unknown.
            ("half\x0b", false),
            ("half\x1b[3~", false),
            ("\x1b[Ahalf\x0b", false),
            ("\x1b[Ahalf\x1b[3~", false),
            ("\thalf\x1b[3;5~", false),
            ("half\x1b[D\x1b[F\x0b", false),
            ("half\x1b[D\x05\x0b", false),
            ("half\x1b[D\x1b[4~\x0b", false),
            ("half\x1b[D\r\x1b[Ahalf\x0b", false),
            // One character at most, when the key goes down.
            ("half\x1b[D\x1b[3~", false),
            ("half\x1b[D\x1b[3;2~", false),
            ("ab\x1b[D\x1b[3;1:1~\x1b[3;1:3~", false),
            ("ab\x1b[D\x1b[3~\x1b[3~", true),
            // Another line is still there.
            ("\x1b[Aone\\\rtwo\x15", false),
            ("one\\\rtwo\x1b[D\x15", false),
            ("\x1b[Aone\x15", true),
        ] {
            let mut t = DraftTracker::default();
            t.feed(keys.as_bytes());
            assert_eq!(t.may_be_empty(), may_be_empty, "{keys:?}");
            // Where that is not certain, it still counts as filled.
            let is_empty = matches!(keys, "") || keys.ends_with('\r');
            assert_eq!(t.holds_text(), !is_empty, "{keys:?}");
        }
        // Nothing to delete.
        for keys in ["\x17", "\x0b", "\x1b\x7f", "\x1b[3~", "\x1b[127;3u"] {
            assert!(!has_text(&[keys]), "{keys:?}");
        }
        let mut t = DraftTracker::restored(true, false);
        assert!(t.may_be_empty() && t.holds_text());
        t.feed(b"x\x0b\x1b[3~");
        assert!(!t.may_be_empty());
        // Such as after a dialog.
        t = DraftTracker::default();
        t.unsure();
        assert!(t.may_be_empty() && t.holds_text());
        t.feed(b"x");
        t.unsure();
        assert!(!t.may_be_empty());
    }

    #[test]
    fn esc_itself_is_not_the_begin_of_another_key() {
        for keys in ["\x1b", "a\x1b", "\x1b[A\x1b", "\x1b[27u", "\x1b[27;1:1u"] {
            assert!(super::has_esc(keys.as_bytes()), "{keys:?}");
        }
        for keys in [
            "",
            "abc",
            "\x1b[A",
            "\x1b[27;1:3u",
            "\x1b[200~x\x1b[201~",
            "\x1bm",
        ] {
            assert!(!super::has_esc(keys.as_bytes()), "{keys:?}");
        }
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
            &["/config", "\r", "search", "\x15", "\x1b[27u"],
            &["\x0f", "\x0f"],
        ] {
            assert!(!has_text(keys), "{keys:?}");
        }
    }

    #[test]
    fn filled_while_typing_or_when_unsure() {
        for keys in [
            // Typed into the menu, or ahead while a command still ran.
            &["/config", "\r", "search", "\x1b[27u"],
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
    fn notices_keys_that_change_the_mode() {
        let count = |chunks: &[&str]| {
            let mut draft = DraftTracker::default();
            chunks.iter().for_each(|c| draft.feed(c.as_bytes()));
            draft.mode_keys()
        };
        for keys in ["\x1b[Z", "\x1b[9;2u", "\x1b[27;2;9~", "\x1b.", "\x1b[44;3u"] {
            assert_eq!(count(&["a", keys]), 1, "{keys:?}");
        }
        assert_eq!(count(&["\x1b[", "Z\x1b[Z"]), 2);
        // Nor does a paste that has lost its end hide it.
        assert_eq!(count(&["\x1b[200~a", "\x1b[Z"]), 1);
        let others = ["a/.\t\r", "\x1bb", "\x1b[9;2:3u", "x\x1b[C\r"];
        for keys in others {
            assert_eq!(count(&[keys]), 0, "{keys:?}");
        }
        // A command, a choice in its menu, and what may be an earlier command.
        for keys in [
            "/permissions\r",
            "/per\t\r",
            "\x1b[A\r",
            "\x12x\r",
            "\x10\r",
            "hello\x17/plan\r",
            "plan\x1b[H/\r",
        ] {
            assert_eq!(count(&[keys]), 1, "{keys:?}");
        }
        assert_eq!(count(&["/permissions\r", "\x1b[B\r", "\x1b"]), 2);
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

    #[test]
    fn what_covers_the_box_is_not_what_is_in_it() {
        // Esc closes a menu, not the text that was typed since.
        assert!(has_text(&["/compact\r", "next", "\x1b"]));
        assert!(!has_text(&["/cost\r", "\x1b"]));
        // The transcript hides a draft and gives it back.
        assert!(has_text(&["draft", "\x0f", "\x1b"]));
        assert!(has_text(&["draft", "\x0f", "\r", "\x0f"]));
        assert!(has_text(&["\x0f"]));
        assert!(!has_text(&["\x0f", "\x0f"]));
        // Esc twice opens a list, but not while the agent works.
        assert!(has_text(&["\x1b", "\x1b"]));
        let mut t = DraftTracker::default();
        t.during_turn(true);
        t.feed(b"\x1b");
        t.feed(b"\x1b");
        assert!(t.escaped() && !t.has_text());
    }

    #[test]
    fn keypad_and_deleting_a_line() {
        assert!(has_text(&["\x1b[57400u"]));
        assert!(!has_text(&["a\x1b[57414u"]));
        assert!(!has_text(&["hello", "\x15"]));
        assert!(has_text(&["one\\\r", "two", "\x15"]));
        assert!(has_text(&["\x1b[200~one\ntwo\x1b[201~", "\x15"]));
        // Esc in an empty box does nothing, so Enter has nothing to send.
        assert!(!has_text(&["\x1b", "\r"]));
    }

    #[test]
    fn dialogs_take_keys_in_every_encoding() {
        use super::{MenuKey::*, menu_keys};
        let keys = |s: &str| menu_keys(s.as_bytes());
        assert_eq!(keys("1"), Some(vec![Number(1)]));
        assert_eq!(keys("\x1b[50u"), Some(vec![Number(2)]));
        assert_eq!(keys("\x1b[50;1:3u"), None);
        assert_eq!(keys("\x1b[13;129u"), Some(vec![Enter]));
        assert_eq!(keys("\x1b[27;1;13~"), Some(vec![Enter]));
        assert_eq!(keys("\x1b[27;2;13~"), None);
        assert_eq!(keys("\x1b[3~"), None);
        assert_eq!(keys("\x1b[B\r"), Some(vec![Other, Enter]));
        assert_eq!(keys("\x1b[1;1:1B\x1b[1;1:3B"), Some(vec![Other]));
        assert_eq!(keys("\x1b[57400u"), Some(vec![Number(1)]));
        assert_eq!(keys("\x1b[49;5u"), None);
        assert_eq!(keys("yes"), None);
        assert_eq!(keys("\x1b"), None);
        assert_eq!(keys("\x1b[200~1\x1b[201~"), None);
    }
}
