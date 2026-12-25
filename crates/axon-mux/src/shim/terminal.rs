//! Headless PTY view. The live Output path always uses the original bytes.

use std::io::Write as _;

use axon_proto::term_frame::{
    ALT_SCREEN, CURSOR_VISIBLE, HISTORY_END, HISTORY_START, MAX_PAYLOAD_LEN, Payload, SYNC_FRAME,
    TermFrame,
};
use unicode_width::UnicodeWidthChar;
use vt100::{Parser, Screen};

const MAX_CONTROL: usize = 512;
const SCROLLBACK: usize = 2000;
/// Every resize sends a snapshot, so bound the scrollback in it.
const HISTORY_LIMIT: usize = 1024 * 1024;
const CAPTURE_JSON_LIMIT: usize = crate::wire::MAX_CONTROL * 3 / 4;

#[derive(Default)]
pub(super) struct Parsed {
    pub replies: Vec<u8>,
    pub queried: bool,
}

pub(super) struct Terminal {
    vt: Parser,
    // Buffer incomplete UTF-8, ESC, CSI or a short OSC query prefix. String
    // payloads never enter the screen parser or its heap.
    pending: Vec<u8>,
    string: Option<u8>,
    alt_saved_cursor: bool,
    // Last printed glyph, for REP (CSI Ps b). vt100 0.16 ignores REP.
    last_char: Option<char>,
    // State of the main screen that vt100 keeps but does not expose.
    saved_cursor: Option<Vec<u8>>,
    margins: bool,
    origin_mode: bool,
    /// Saved and restored together with the cursor.
    saved_origin_mode: bool,
    // DECAWM, which vt100 0.16 ignores.
    no_wrap: bool,
}

impl Terminal {
    pub(super) fn new(cols: u16, rows: u16) -> Self {
        Self {
            vt: Parser::new(rows, cols, SCROLLBACK),
            pending: Vec::new(),
            string: None,
            alt_saved_cursor: false,
            last_char: None,
            saved_cursor: None,
            margins: false,
            origin_mode: false,
            saved_origin_mode: false,
            no_wrap: false,
        }
    }

    pub(super) fn safe(&self) -> bool {
        self.pending.is_empty() && self.string.is_none()
    }

    /// Only the input stream can cancel or terminate an incomplete token.
    /// A snapshot reads the last complete grid and leaves this state intact.
    fn degrade(&mut self) {
        self.pending.clear();
        self.string = None;
    }

    fn color_query(&self) -> bool {
        self.string == Some(b']') && matches!(self.pending.as_slice(), b"10;?" | b"11;?" | b"12;?")
    }

    pub(super) fn process(&mut self, mut bytes: &[u8]) -> Parsed {
        let mut parsed = Parsed::default();
        while let Some((&byte, rest)) = bytes.split_first() {
            if self.safe() && byte.is_ascii() && byte != 0x1b {
                let n = rest
                    .iter()
                    .position(|b| !b.is_ascii() || *b == 0x1b)
                    .map_or(bytes.len(), |i| i + 1);
                if self.vt.screen().size().0 == 1 {
                    for &ascii in &bytes[..n] {
                        self.character(ascii as char);
                    }
                } else {
                    self.vt.process(&bytes[..n]);
                    if let Some(&c) = bytes[..n].iter().rfind(|b| matches!(b, b' '..=b'~')) {
                        self.last_char = Some(c.into());
                    }
                }
                bytes = &bytes[n..];
                continue;
            }
            bytes = rest;
            // ESC can start a new command or finish OSC with ST, even when
            // the two bytes of ST arrive in different PTY reads.
            if self.string == Some(b']') && self.pending.last() == Some(&0x1b) {
                parsed.queried |= byte == b'\\';
                self.degrade();
                self.pending.push(0x1b);
            }
            match byte {
                0x1b if self.color_query() => self.pending.push(byte),
                0x1b => {
                    self.degrade();
                    self.pending.push(byte);
                }
                0x18 | 0x1a => self.degrade(), // CAN / SUB
                7 if self.string == Some(b']') => {
                    parsed.queried |= self.color_query();
                    self.degrade();
                }
                _ if self.string == Some(b']') && self.pending.len() < 5 => self.pending.push(byte),
                _ if self.string.is_some() => continue,
                _ if self.pending.first() == Some(&0x1b) => self.escape(byte, &mut parsed),
                _ => {
                    if !matches!(byte, 0x80..=0xbf) {
                        self.pending.clear();
                    }
                    self.pending.push(byte);
                    match str::from_utf8(&self.pending) {
                        Ok(s) => {
                            self.character(s.chars().next().unwrap());
                            self.pending.clear();
                        }
                        Err(e) if e.error_len().is_some() => self.pending.clear(),
                        Err(_) => {}
                    }
                }
            }
        }
        parsed.queried |= !parsed.replies.is_empty();
        parsed
    }

    fn character(&mut self, c: char) {
        // vt100 0.16 subtracts the glyph width and the scroll count from
        // unsigned coordinates. Handle the protocol's 1xN/Nx1 grids here.
        let (rows, cols) = self.vt.screen().size();
        let c = if cols == 1 && c.width() == Some(2) {
            '?'
        } else {
            c
        };
        if rows == 1 && self.vt.screen().cursor_position().1 + c.width().unwrap_or(0) as u16 > cols
        {
            self.vt.process(b"\r\n");
        }
        self.vt.process(c.encode_utf8(&mut [0; 4]).as_bytes());
        if c.width().is_some_and(|width| width > 0) {
            self.last_char = Some(c);
        }
    }

    /// Repeats the last glyph. Programs use REP within one line, so a line
    /// width bounds the work a hostile count can cause.
    fn repeat(&mut self, count: u16) {
        if let Some(c) = self.last_char {
            for _ in 0..count.clamp(1, self.vt.screen().size().1) {
                self.character(c);
            }
        }
    }

    fn escape(&mut self, byte: u8, parsed: &mut Parsed) {
        if byte < 0x20 {
            self.vt.process(&[byte]);
            return;
        }
        if byte >= 0x7f {
            return;
        }
        if self.pending.len() == 1 {
            match byte {
                b']' | b'P' | b'_' | b'^' | b'X' => {
                    self.string = Some(byte);
                    self.pending.clear();
                    return;
                }
                b'[' => {
                    self.pending.push(byte);
                    return;
                }
                _ => {}
            }
        }
        let csi = self.pending.starts_with(b"\x1b[");
        if self.pending.len() <= MAX_CONTROL {
            self.pending.push(byte);
        }
        let final_start = if csi { 0x40 } else { 0x30 };
        if byte < final_start {
            return;
        }
        if self.pending.len() <= MAX_CONTROL {
            match self.pending.as_slice() {
                // One at a time: a mode can switch the grid for the next one.
                [0x1b, b'[', b'?', modes @ .., op @ (b'h' | b'l')] if modes.contains(&b';') => {
                    let (modes, op) = (modes.to_vec(), *op);
                    for mode in modes.split(|b| *b == b';') {
                        self.pending = [b"\x1b[?", mode, &[op]].concat();
                        self.control(parsed);
                    }
                }
                _ => self.control(parsed),
            }
        }
        self.pending.clear();
    }

    /// Runs the complete sequence in `pending`.
    fn control(&mut self, parsed: &mut Parsed) {
        self.track_state();
        let replies = &mut parsed.replies;
        match self.pending.as_slice() {
            b"\x1b[?u" => parsed.queried = true,
            b"\x1b[c" | b"\x1b[0c" => replies.extend_from_slice(b"\x1b[?1;2c"),
            b"\x1b[5n" => replies.extend_from_slice(b"\x1b[0n"),
            b"\x1b[6n" | b"\x1b[?6n" => {
                let prefix = if self.pending[2] == b'?' { "?" } else { "" };
                let (y, x) = self.vt.screen().cursor_position();
                let col = (x + 1).min(self.vt.screen().size().1);
                write!(replies, "\x1b[{prefix}{};{col}R", y + 1).unwrap();
            }
            [0x1b, b'[', args @ .., b'b'] if args.iter().all(u8::is_ascii_digit) => {
                let count = args.iter().fold(0u16, |n, b| {
                    n.saturating_mul(10).saturating_add(u16::from(b - b'0'))
                });
                self.repeat(count);
            }
            b"\x1b[3J" => self.clear_history(),
            b"\x1b[?1047h" => self.vt.process(b"\x1b[?47h"),
            b"\x1b[?1047l" => self.vt.process(b"\x1b[?47l"),
            _ => {
                clamp_count(&mut self.pending, self.vt.screen().size());
                self.vt.process(&self.pending);
            }
        }
    }

    /// Remembers what a complete sequence changes in the state that vt100
    /// ignores or hides. Must run before vt100 processes it.
    fn track_state(&mut self) {
        let screen = self.vt.screen();
        let main = !screen.alternate_screen();
        let save_cursor = || {
            let (y, x) = screen.cursor_position();
            let mut saved = format!("\x1b[{};{}H", y + 1, x + 1).into_bytes();
            saved.extend(screen.attributes_formatted());
            saved.extend_from_slice(b"\x1b7");
            Some(saved)
        };
        match self.pending.as_slice() {
            b"\x1b7" if main => {
                self.saved_cursor = save_cursor();
                self.saved_origin_mode = self.origin_mode;
            }
            b"\x1b8" if main => self.origin_mode = self.saved_origin_mode,
            b"\x1bc" => {
                self.saved_cursor = None;
                (self.margins, self.no_wrap) = (false, false);
                (self.origin_mode, self.saved_origin_mode) = (false, false);
            }
            // vt100 ignores the soft reset, clients do not.
            b"\x1b[!p" => self.no_wrap = false,
            [0x1b, b'[', args @ .., b'r']
                if main && args.iter().all(|b| b.is_ascii_digit() || *b == b';') =>
            {
                let rows = screen.size().0;
                let mut args = args.split(|b| *b == b';').map(|arg| {
                    str::from_utf8(arg)
                        .ok()
                        .and_then(|arg| arg.parse::<u16>().ok())
                        .filter(|n| *n > 0)
                });
                let top = args.next().flatten().unwrap_or(1);
                let bottom = args.next().flatten().unwrap_or(rows).min(rows);
                self.margins = top < bottom && (top, bottom) != (1, rows);
            }
            [0x1b, b'[', b'?', mode @ .., op @ (b'h' | b'l')] => {
                let on = *op == b'h';
                match mode {
                    b"6" if main => self.origin_mode = on,
                    b"7" => self.no_wrap = !on,
                    b"1049" if on => {
                        self.alt_saved_cursor = true;
                        if main {
                            self.saved_cursor = save_cursor();
                            self.saved_origin_mode = self.origin_mode;
                        }
                    }
                    b"1049" => self.origin_mode = self.saved_origin_mode,
                    b"47" | b"1047" if on => self.alt_saved_cursor = false,
                    _ => {}
                }
            }
            _ => {}
        }
    }

    /// vt100 ignores ED 3 and has no other way to drop only its scrollback.
    /// Programs that print everything again would leave a copy of it there.
    fn clear_history(&mut self) {
        let screen = self.vt.screen();
        // Margins cannot be read back. Better keep the history than lose them.
        let origin_mode = self.origin_mode || self.saved_origin_mode;
        if screen.alternate_screen() || self.margins || origin_mode {
            return;
        }
        let (rows, cols) = screen.size();
        let mut old = std::mem::replace(&mut self.vt, Parser::new(rows, cols, SCROLLBACK));
        let main = old.screen().contents_formatted();
        let modes = old.screen().input_mode_formatted();
        switch_grid(&mut old);
        self.vt.process(b"\x1b[?47h");
        self.vt.process(&old.screen().contents_formatted());
        self.vt.process(b"\x1b[?47l");
        if let Some(saved) = &self.saved_cursor {
            self.vt.process(saved);
        }
        self.vt.process(&main);
        self.vt.process(&modes);
    }

    pub(super) fn resize(&mut self, cols: u16, rows: u16) {
        if cols < self.vt.screen().size().1 {
            // vt100's set_size can leave a wide leader without its second
            // cell. Erase split glyphs on both grids before shrinking.
            for _ in 0..2 {
                let screen = self.vt.screen();
                let (y, x) = screen.cursor_position();
                let mut erase = Vec::new();
                for row in 0..rows.min(screen.size().0) {
                    if screen.cell(row, cols - 1).is_some_and(vt100::Cell::is_wide) {
                        write!(erase, "\x1b[{};{cols}H\x1b[X", row + 1).unwrap();
                    }
                }
                if !erase.is_empty() {
                    write!(erase, "\x1b[{};{}H", y + 1, x + 1).unwrap();
                    self.vt.process(b"\x1b[?6l");
                    if !self.vt.screen().alternate_screen() {
                        self.origin_mode = false;
                    }
                    self.vt.process(&erase);
                }
                switch_grid(&mut self.vt);
            }
        }
        self.vt.screen_mut().set_size(rows, cols);
    }

    pub(super) fn modes(&self) -> crate::proc::TermModes {
        let screen = self.vt.screen();
        crate::proc::TermModes {
            bracketed_paste: screen.bracketed_paste(),
            cursor_shown: !screen.hide_cursor(),
        }
    }

    pub(super) fn snapshot(&self, stream_id: u32) -> TermFrame {
        let screen = self.vt.screen();
        let (rows, cols) = screen.size();
        let (cursor_y, cursor_x) = screen.cursor_position();
        let mut flags = SYNC_FRAME;
        if !screen.hide_cursor() {
            flags |= CURSOR_VISIBLE;
        }
        if screen.alternate_screen() {
            flags |= ALT_SCREEN;
        }

        TermFrame {
            flags,
            stream_id,
            payload: Payload::HydrateSnapshot {
                cursor_x,
                cursor_y,
                cols,
                rows,
                raw_bytes: self.restore(),
            },
        }
    }

    fn restore(&self) -> Vec<u8> {
        let screen = self.vt.screen();
        // Switch a clone to read the inactive grid. DECRST 1049 restores
        // the saved cursor and SGR, whereas DEC 47 only swaps the grids.
        let mut other = Parser::new(1, 1, 0);
        *other.screen_mut() = screen.clone();
        if screen.alternate_screen() && self.alt_saved_cursor {
            other.process(b"\x1b[?1049l");
        } else {
            switch_grid(&mut other);
        }
        let mut raw =
            b"\x1b[?2026h\x1b[?1049l\x1b[?6l\x1b[r\x1b[?7h\x1b[?9;1000;1002;1003;1005;1006l"
                .to_vec();
        let mut screens = Vec::new();
        if screen.alternate_screen() {
            paint(&mut screens, other.screen());
            screens.extend_from_slice(b"\x1b[?1049h");
        } else {
            screens.extend_from_slice(b"\x1b[?47h");
            paint(&mut screens, other.screen());
            screens.extend_from_slice(b"\x1b[?47l");
        }
        paint(&mut screens, screen);
        screens.extend(screen.input_mode_formatted());
        if self.no_wrap {
            screens.extend_from_slice(b"\x1b[?7l");
        }
        screens.extend_from_slice(b"\x1b[?2026l");
        if other.screen().alternate_screen() {
            switch_grid(&mut other);
        }
        // Two dense screens can take all the room.
        let room = MAX_PAYLOAD_LEN.saturating_sub(1024 + raw.len() + screens.len());
        raw.extend_from_slice(HISTORY_START);
        replay_history(&mut raw, other.screen_mut(), room.min(HISTORY_LIMIT));
        raw.extend_from_slice(HISTORY_END);
        raw.extend(screens);
        raw
    }

    pub(super) fn capture(&mut self, lines: usize, keep_ansi: bool) -> String {
        let screen = self.vt.screen_mut();
        let (rows, cols) = screen.size();
        screen.set_scrollback(0);
        let mut count = usize::from(rows);
        let mut page = Vec::new();
        let mut output = Vec::new();
        let mut remaining = CAPTURE_JSON_LIMIT;
        'pages: while count > 0 && output.len() < lines {
            // vt100 iterates top to bottom. Consume each page newest first.
            if keep_ansi {
                page.extend(screen.rows_formatted(0, cols).take(count).map(|row| {
                    let mut line = String::from_utf8_lossy(&row).into_owned();
                    if !line.is_empty() {
                        line.push_str("\x1b[m");
                    }
                    line
                }));
            } else {
                page.extend(screen.rows(0, cols).take(count));
            }
            while let Some(line) = page.pop() {
                if output.is_empty() && line.is_empty() {
                    continue;
                }
                // Two bytes for the JSON quotes or each escaped newline.
                // ESC becomes \u001b, so count all C0 bytes conservatively.
                let cost = 2 + line
                    .bytes()
                    .map(|b| match b {
                        0..=0x1f => 6,
                        b'"' | b'\\' => 2,
                        _ => 1,
                    })
                    .sum::<usize>();
                if cost > remaining {
                    break 'pages;
                }
                remaining -= cost;
                output.push(line);
                if output.len() == lines {
                    break 'pages;
                }
            }
            // The oldest page may overlap the previous one. Only read its
            // newly exposed prefix, using vt100's clamped offset.
            let offset = screen.scrollback();
            screen.set_scrollback(offset + usize::from(rows));
            count = screen.scrollback() - offset;
        }
        screen.set_scrollback(0);
        output.reverse();
        output.join("\n")
    }
}

// vt100 inserts the full ICH count before truncating. Bound ICH, IL and SD
// only for a single explicit count. Other CSI commands share their final byte.
fn clamp_count(seq: &mut Vec<u8>, (rows, cols): (u16, u16)) {
    let (args, op) = match seq.as_slice() {
        [0x1b, b'[', args @ .., op @ (b'@' | b'L' | b'T')]
            if !args.is_empty() && args.iter().all(u8::is_ascii_digit) =>
        {
            (args, *op)
        }
        _ => return,
    };
    let limit = if op == b'@' { cols } else { rows };
    let mut count = 0u16;
    for &digit in args {
        count = count
            .saturating_mul(10)
            .saturating_add(u16::from(digit - b'0'));
        if count > limit {
            seq.clear();
            write!(seq, "\x1b[{limit}{}", op as char).unwrap();
            break;
        }
    }
}

fn switch_grid(vt: &mut Parser) {
    vt.process(if vt.screen().alternate_screen() {
        b"\x1b[?47l"
    } else {
        b"\x1b[?47h"
    });
}

/// Prints the scrollback and scrolls it off the screen, oldest row first.
/// Without room for everything, the newest rows stay.
fn replay_history(raw: &mut Vec<u8>, screen: &mut Screen, mut room: usize) {
    let (rows, cols) = screen.size();
    let mut lines = Vec::new();
    for offset in 1..=SCROLLBACK {
        screen.set_scrollback(offset);
        if screen.scrollback() < offset {
            break;
        }
        // Rows keep the width they had when they left the screen, so a
        // narrower one can end in the middle of a wide glyph.
        let split = screen.cell(0, cols - 1).is_some_and(vt100::Cell::is_wide);
        let width = cols - u16::from(split);
        let mut line = Vec::new();
        if width > 0 {
            line = screen.rows_formatted(0, width).next().unwrap_or_default();
        }
        line.extend_from_slice(b"\x1b[m");
        line.extend_from_slice(if offset == 1 {
            b"\r\n"
        } else {
            line_end(screen, cols)
        });
        if line.len() > room {
            break;
        }
        room -= line.len();
        lines.push(line);
    }
    screen.set_scrollback(0);
    if lines.is_empty() {
        return;
    }
    raw.extend_from_slice(b"\x1b[m\x1b[H\x1b[J");
    raw.extend(lines.into_iter().rev().flatten());
    raw.extend(std::iter::repeat_n(b'\n', usize::from(rows) - 1));
}

/// Ends the top row. A wrapped line continues, so that clients can reflow it.
/// vt100 does not mark rows that wrap because a wide glyph does not fit.
fn line_end(screen: &Screen, cols: u16) -> &'static [u8] {
    let same_width = screen.cell(0, cols - 1).is_some() && screen.cell(0, cols).is_none();
    let full = screen
        .cell(0, cols - 1)
        .is_some_and(|cell| cell.has_contents() || cell.is_wide_continuation());
    if screen.size().0 > 1 && same_width && full && screen.row_wrapped(0) {
        // Wrap now, as the next row may start with a gap.
        b" \x08\x1b[X"
    } else {
        b"\r\n"
    }
}

fn paint(raw: &mut Vec<u8>, screen: &Screen) {
    let formatted = screen.contents_formatted();
    if formatted.len() <= (MAX_PAYLOAD_LEN - 1024) / 2 {
        raw.extend(formatted);
        return;
    }
    // Two 512x512 grids with per-cell truecolor can exceed the frame limit.
    // Keep each base character (<= 4 bytes/cell), position and current SGR.
    raw.extend_from_slice(b"\x1b[m\x1b[H\x1b[J");
    let (rows, cols) = screen.size();
    for y in 0..rows {
        if y > 0 && !screen.row_wrapped(y - 1) {
            write!(raw, "\x1b[{};1H", y + 1).unwrap();
        }
        for x in 0..cols {
            let cell = screen.cell(y, x).unwrap();
            if !cell.is_wide_continuation() {
                let c = cell.contents().chars().next().unwrap_or(' ');
                raw.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
            }
        }
    }
    raw.extend(screen.cursor_state_formatted());
    raw.extend(screen.attributes_formatted());
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::term_frame::split_history;

    fn decode(term: &Terminal, expected_flags: u16) -> Vec<u8> {
        let frame = term.snapshot(7);
        let decoded = TermFrame::decode(&frame.encode().unwrap()).unwrap();
        assert_eq!(frame, decoded);
        assert_eq!(decoded.stream_id, 7);
        assert_eq!(decoded.flags, SYNC_FRAME | expected_flags);
        let Payload::HydrateSnapshot {
            cursor_x,
            cursor_y,
            cols,
            rows,
            raw_bytes,
        } = decoded.payload
        else {
            panic!("expected snapshot");
        };
        assert_eq!(
            (cols, rows),
            (term.vt.screen().size().1, term.vt.screen().size().0)
        );
        assert_eq!((cursor_y, cursor_x), term.vt.screen().cursor_position());
        raw_bytes
    }

    #[test]
    fn rep_repeats_the_last_glyph() {
        let line = |bytes: &[u8]| {
            let mut term = Terminal::new(10, 3);
            term.process(bytes);
            term.capture(3, false)
        };
        assert_eq!(line(b"-\x1b[4b|"), "-----|");
        assert_eq!(line("─\x1b[9b".as_bytes()), "─".repeat(10));
        assert_eq!(line("界\x1b[2b|".as_bytes()), "界界界|");
        // SGR and cursor moves between the glyph and REP keep the glyph.
        assert_eq!(line(b"ab\x1b[31m\x1b[2b"), "abbb");
        // A missing or zero count means one. No glyph means no output.
        assert_eq!(line(b"x\x1b[b"), "xx");
        assert_eq!(line(b"x\x1b[0b"), "xx");
        assert_eq!(line(b"\x1b[5b|"), "|");
        // Huge counts stop at one line width.
        assert_eq!(line(b"x\x1b[99999999b").matches('x').count(), 11);
        // The sequence can be split across PTY reads.
        let mut term = Terminal::new(10, 3);
        for part in [&b"-\x1b"[..], b"[", b"3", b"b"] {
            term.process(part);
        }
        assert_eq!(term.capture(3, false), "----");
        // Single-row and single-column grids must not panic.
        for (cols, rows) in [(1, 1), (1, 5), (5, 1)] {
            Terminal::new(cols, rows).process("界\x1b[50bx\x1b[50b".as_bytes());
        }
    }

    // A client that hydrates from the snapshot must see the full rule.
    #[test]
    fn snapshot_keeps_rules_drawn_with_rep() {
        let mut term = Terminal::new(128, 3);
        term.process("─\x1b[127b\r\n> hi".as_bytes());
        let Payload::HydrateSnapshot { raw_bytes, .. } = term.snapshot(1).payload else {
            panic!("expected snapshot");
        };
        let mut client = Parser::new(3, 128, 0);
        client.process(&raw_bytes);
        let rows: Vec<_> = client.screen().rows(0, 128).collect();
        assert_eq!(rows[0], "─".repeat(128));
        assert_eq!(rows[1], "> hi");
    }

    #[test]
    fn snapshots_preserve_partial_codepoints_and_controls() {
        for token in [
            "😀",
            "界",
            "\x1b[?1;2004h",
            "\x1b(B",
            "\x1b]52;c;dA==\x07",
            "\x1b_Gfoo\x1b\\",
            "\x1bPq123\x1b\\",
        ] {
            let mut uninterrupted = Terminal::new(8, 2);
            uninterrupted.process(token.as_bytes());
            let expected = decode(&uninterrupted, CURSOR_VISIBLE);
            for i in 1..token.len() {
                let mut term = Terminal::new(8, 2);
                let before = decode(&term, CURSOR_VISIBLE);
                let (head, tail) = token.as_bytes().split_at(i);
                term.process(head);
                assert_eq!(decode(&term, CURSOR_VISIBLE), before);
                assert!(!term.safe(), "{token:?} cut at {i}");
                term.process(tail);
                assert!(term.safe());
                assert_eq!(
                    decode(&term, CURSOR_VISIBLE),
                    expected,
                    "{token:?} cut at {i}"
                );
                if token == "界" || token == "😀" {
                    assert_eq!(term.capture(1, false), token);
                }
            }
        }
    }

    #[test]
    fn long_sequences_stay_bounded_until_terminated_by_input() {
        for (prefix, tail) in [
            (b"\x1b[".as_slice(), b"m".as_slice()),
            (b"\x1b]52;", b"AAAA\x07"),
            (b"\x1b_G", b"AAAA\x1b\\"),
        ] {
            let mut term = Terminal::new(8, 2);
            term.process(prefix);
            term.process(&vec![b'2'; 1024 * 1024]);
            decode(&term, CURSOR_VISIBLE);
            assert!(!term.safe());
            assert!(term.pending.len() <= MAX_CONTROL + 1);
            term.process(tail);
            assert!(term.safe());
            term.process(b"alive");
            assert_eq!(term.capture(1, false), "alive");
        }
    }

    #[test]
    fn only_single_numeric_ich_il_and_sd_counts_are_clamped() {
        // Test the actual bytes, since vt100 can render distinct commands alike.
        for seq in [
            "\x1b[1 @",
            "\x1b[999 @",
            "\x1b[1;2;3;4;5T",
            "\x1b[999;2;3;4;5T",
            "\x1b[999;2L",
            "\x1b[?999T",
            "\x1b[999:1@",
            "\x1b[@",
            "\x1b[L",
            "\x1b[T",
            "\x1b[999m",
            "\x1b[008@",
            "\x1b[2L",
            "\x1b[0T",
        ] {
            let mut bytes = seq.as_bytes().to_vec();
            clamp_count(&mut bytes, (2, 8));
            assert_eq!(bytes, seq.as_bytes(), "{seq:?}");
        }
        for (seq, expected) in [
            ("\x1b[999999999999@", "\x1b[8@"),
            ("\x1b[3L", "\x1b[2L"),
            ("\x1b[003T", "\x1b[2T"),
        ] {
            let mut bytes = seq.as_bytes().to_vec();
            clamp_count(&mut bytes, (2, 8));
            assert_eq!(bytes, expected.as_bytes(), "{seq:?}");
        }
    }

    #[test]
    fn restore_both_screens_cursor_and_modes_without_side_effects() {
        let mut term = Terminal::new(16, 4);
        term.process(b"\x1b[31mnormal\x1b]52;c;U0VDUkVU\x07\x1b[?1049h\x1b[32m");
        term.process(b"\x1b[?2026h\x1b[?1;2004;1002;1006h\x1b[?25l\x1b[2;3Halt\x1b[?2026l");
        let raw = decode(&term, ALT_SCREEN);
        assert!(!String::from_utf8_lossy(&raw).contains("U0VDUkVU"));
        assert!(!raw.windows(4).any(|s| s == b"\x1b]52"));
        let mut target = Parser::new(4, 16, 0);
        target.process(&raw);
        assert!(target.screen().alternate_screen());
        assert_eq!(target.screen().contents(), "\n  alt");
        assert_eq!(target.screen().cursor_position(), (1, 5));
        assert_eq!(target.screen().fgcolor(), vt100::Color::Idx(2));
        assert!(target.screen().hide_cursor());
        assert!(target.screen().application_cursor());
        assert!(target.screen().bracketed_paste());
        assert_eq!(
            target.screen().mouse_protocol_mode(),
            vt100::MouseProtocolMode::ButtonMotion
        );
        assert_eq!(
            target.screen().mouse_protocol_encoding(),
            vt100::MouseProtocolEncoding::Sgr
        );
        target.process(b"\x1b[?1049l");
        assert_eq!(target.screen().contents(), "normal");
        assert_eq!(target.screen().cursor_position(), (0, 6));
        assert_eq!(target.screen().fgcolor(), vt100::Color::Idx(1));
        assert_eq!(term.capture(1, false), "  alt");

        term.process(b"\x1b[?1049l\x1b[?1;2004;1002;1006l\x1b[?25h");
        target.process(b"\x1b[?1049hgarbage");
        target.process(&decode(&term, CURSOR_VISIBLE));
        assert!(!target.screen().alternate_screen());
        assert!(!target.screen().bracketed_paste());
        assert_eq!(
            target.screen().mouse_protocol_mode(),
            vt100::MouseProtocolMode::None
        );
        assert_eq!(target.screen().contents(), "normal");
        target.process(b"\x1b[?47h");
        assert_eq!(target.screen().contents(), "\n  alt");
    }

    #[test]
    fn query_detection_survives_every_read_boundary() {
        for query in [
            "\x1b[6n",
            "\x1b[?6n",
            "\x1b[5n",
            "\x1b[c",
            "\x1b[0c",
            "\x1b[?u",
            "\x1b]10;?\x07",
            "\x1b]11;?\x1b\\",
            "\x1b]12;?\x07",
        ] {
            for i in 1..query.len() {
                let mut term = Terminal::new(8, 2);
                let (head, tail) = query.as_bytes().split_at(i);
                assert!(!term.process(head).queried);
                let parsed = term.process(tail);
                assert!(parsed.queried, "{query:?} at {i}");
                assert_eq!(
                    parsed.replies.is_empty(),
                    query.starts_with("\x1b]") || query.ends_with('u')
                );
                assert!(term.safe());
                assert!(!term.process(b"ok").queried);
            }
        }
        let mut term = Terminal::new(8, 2);
        for other in [
            "\x1b]10;?x\x07",
            "\x1b]11;?\x18",
            "\x1b]12;?\x1b[2J",
            "\x1b]52;c;?\x07",
            "\x1b[?1u",
            "\x1b[0n",
            "\x1b[?1;2c",
        ] {
            assert!(!term.process(other.as_bytes()).queried, "{other:?}");
            assert!(term.safe());
        }
    }

    #[test]
    fn replies_follow_the_query_position_even_inside_one_read() {
        let mut term = Terminal::new(4, 2);
        assert!(term.process(b"a\x1b[").replies.is_empty());
        assert_eq!(
            term.process(b"6nbcd\x1b[6nX\x1b[?6n").replies,
            b"\x1b[1;2R\x1b[1;4R\x1b[?2;2R"
        );
        assert_eq!(
            term.process(b"\x1b[c\x1b[0c\x1b[5n").replies,
            b"\x1b[?1;2c\x1b[?1;2c\x1b[0n"
        );
        assert!(
            term.process(b"\x1b[?1;2c\x1b[0n\x1b[6;1R\x1b]52;c;?\x07")
                .replies
                .is_empty()
        );
    }

    #[test]
    fn capture_preserves_ansi_on_request_and_uses_bounded_history() {
        let mut term = Terminal::new(12, 2);
        term.process(b"first\r\nsecond\r\nthird\r\n\x1b[31mfourth\x1b[0m\r\n");
        assert_eq!(term.capture(0, false), "");
        assert_eq!(term.capture(3, false), "second\nthird\nfourth");
        assert_eq!(
            term.capture(usize::MAX, false),
            "first\nsecond\nthird\nfourth"
        );
        assert!(term.capture(1, true).contains("\x1b[31mfourth"));
    }

    #[test]
    fn capture_evicts_oldest_rows_and_restores_the_live_view() {
        let mut term = Terminal::new(12, 24);
        for i in 0..2050 {
            term.process(format!("{i}\r\n").as_bytes());
        }
        let recent = term.capture(40, true);
        assert_eq!(term.vt.screen().scrollback(), 0);
        assert!(
            recent
                .lines()
                .eq((2010..2050).map(|i| format!("{i}\x1b[m")))
        );

        // The live view has 23 numbered rows and an empty cursor row,
        // in addition to exactly 2000 rows of retained history.
        let history = term.capture(usize::MAX, false);
        assert!(history.lines().eq((27..2050).map(|i| i.to_string())));
        assert_eq!(term.vt.screen().scrollback(), 0);
        term.process(b"next");
        assert_eq!(term.capture(2, false), "2049\nnext");
    }

    #[test]
    fn capture_trims_only_trailing_empty_rows_across_pages() {
        let mut term = Terminal::new(12, 3);
        term.process(b"first\r\n\r\nthird\r\n\r\n\r\n\r\n");
        assert_eq!(term.capture(3, false), "first\n\nthird");
        assert_eq!(term.capture(2, true), "\nthird\x1b[m");
        assert_eq!(term.vt.screen().scrollback(), 0);
    }

    #[test]
    fn capture_bounds_dense_truecolor_history_after_json_escaping() {
        let mut term = Terminal::new(104, 24);
        let row = b"\x1b[38;2;100;123;192m\"\x1b[38;2;112;123;192m\\".repeat(48);
        for i in 0..2000 {
            term.process(&row);
            term.process(format!("\x1b[m{i}\r\n").as_bytes());
        }
        let captured = term.capture(2000, true);
        assert_eq!(term.vt.screen().scrollback(), 0);
        let bytes = serde_json::to_vec(&captured).unwrap().len();
        assert!(bytes < crate::wire::MAX_CONTROL);
        assert!(bytes <= CAPTURE_JSON_LIMIT);
        let count = captured.lines().count();
        assert!((1000..2000).contains(&count));
        for (line, i) in captured.lines().zip(2000 - count..2000) {
            assert!(line.starts_with("\x1b[38;2;100;123;192m\""));
            assert!(line.ends_with(&format!("{i}\x1b[m")));
        }
        assert_eq!(term.capture(2000, false).lines().count(), 2000);
    }

    #[test]
    fn resize_across_wide_cells_and_pending_wrap_at_minimum_size() {
        let mut term = Terminal::new(8, 4);
        term.process("界\x1b[?1049h界".as_bytes());
        term.resize(1, 1);
        term.process(b"\x1b[Hxy\x1b[?1049l\x1b[H");
        term.process("ab界".as_bytes());
        assert_eq!(term.capture(1, false), "?");
        assert_eq!(term.vt.screen().cursor_position(), (0, 1));
        decode(&term, CURSOR_VISIBLE);
    }

    #[test]
    fn dense_truecolor_grid_still_fits_one_protocol_frame() {
        let mut term = Terminal::new(512, 512);
        let row = b"\x1b[38;2;100;123;192mA\x1b[38;2;112;123;192mB".repeat(256);
        for _ in 0..512 {
            term.process(&row);
        }
        assert!(term.vt.screen().contents_formatted().len() > MAX_PAYLOAD_LEN);
        let raw = decode(&term, CURSOR_VISIBLE);
        let mut target = Parser::new(512, 512, 0);
        target.process(&raw);
        assert!(target.screen().contents() == term.vt.screen().contents());
        assert_eq!(target.screen().cursor_position(), (511, 512));
        assert_eq!(target.screen().fgcolor(), term.vt.screen().fgcolor());
    }

    /// All rows, history first, with attributes and wrapping.
    fn rows(vt: &mut Parser) -> Vec<(Vec<u8>, bool)> {
        let screen = vt.screen_mut();
        let (rows, cols) = screen.size();
        screen.set_scrollback(usize::MAX);
        let mut all = Vec::new();
        while screen.scrollback() > 0 {
            all.push((
                screen.rows_formatted(0, cols).next().unwrap(),
                screen.row_wrapped(0),
            ));
            screen.set_scrollback(screen.scrollback() - 1);
        }
        all.extend(
            screen
                .rows_formatted(0, cols)
                .zip((0..rows).map(|y| screen.row_wrapped(y))),
        );
        all
    }

    fn assert_restores(term: &mut Terminal, client: &mut Parser) {
        let raw = term.restore();
        client.process(&raw);
        let mut expected = rows(&mut term.vt);
        let height = usize::from(term.vt.screen().size().0);
        // The last row above the screen no longer continues on it.
        if let Some(i) = expected.len().checked_sub(height + 1) {
            expected[i].1 = false;
        }
        assert_eq!(rows(client), expected);
        let (screen, own) = (client.screen(), term.vt.screen());
        assert_eq!(screen.cursor_position(), own.cursor_position());
        assert_eq!(screen.fgcolor(), own.fgcolor());
        assert_eq!(screen.input_mode_formatted(), own.input_mode_formatted());
        assert_eq!(own.scrollback(), 0);
    }

    #[test]
    fn snapshot_restores_the_history_once() {
        let mut term = Terminal::new(12, 4);
        term.process("plain\r\n\r\n\x1b[31mred \x1b[1;44mbold\x1b[m\r\n".as_bytes());
        term.process("界界界界界界界界\r\nx界界界界界界界\r\n".as_bytes());
        term.process(b"a line that is wrapped more than once\r\n");
        // A continuation that starts with a gap, and a coloured rest of a row.
        term.process(b"123456789012   gap\r\n\x1b[42mgreen\x1b[K\x1b[m\r\n    indented\r\n");
        term.process(b"\x1b[?2004h\x1b[35mlast\r\nrow\x1b[4D");
        let mut client = Parser::new(4, 12, SCROLLBACK);
        client.process(b"old\r\n\x1b[41mstale");
        assert_restores(&mut term, &mut client);
        let count = rows(&mut client).len();
        assert!(count > 15);
        // Reconnecting replaces the scrollback instead of adding to it. vt100 ignores ED 3.
        let mut terminal = Terminal::new(12, 4);
        for _ in 0..3 {
            terminal.process(&term.restore());
            assert_eq!(rows(&mut terminal.vt).len(), count);
        }
        term.process(b"\r\nmore\r\nand more");
        let mut client = Parser::new(4, 12, SCROLLBACK);
        assert_restores(&mut term, &mut client);
    }

    #[test]
    fn snapshot_restores_history_in_small_grids_and_after_resizing() {
        for (cols, rows) in [(1, 1), (2, 1), (1, 4), (2, 2), (12, 1), (3, 2)] {
            let mut term = Terminal::new(cols, rows);
            term.process("ab界cd\r\n\r\nxyz 界界 end".as_bytes());
            assert_restores(&mut term, &mut Parser::new(rows, cols, SCROLLBACK));
        }
        for cols in [6, 20] {
            let mut term = Terminal::new(12, 3);
            term.process("wrapped 界界界界 text\r\n  two\r\n3\r\n4\r\n5\r\n".as_bytes());
            term.resize(cols, 3);
            term.process(b"6\r\n7\r\n8");
            let mut client = Parser::new(3, cols, SCROLLBACK);
            client.process(&term.restore());
            let text = |vt: &mut Parser| -> Vec<_> {
                vt.screen_mut().set_scrollback(usize::MAX);
                let rows = rows(vt);
                rows.into_iter()
                    .map(|(line, _)| {
                        let mut row = Parser::new(1, cols, 0);
                        row.process(&line);
                        row.screen().contents()
                    })
                    .collect()
            };
            assert_eq!(text(&mut client), text(&mut term.vt));
        }
    }

    #[test]
    fn history_of_the_main_screen_survives_the_alternate_screen() {
        let mut term = Terminal::new(12, 3);
        term.process(b"1\r\n2\r\n3\r\n4\r\n5");
        let expected = rows(&mut term.vt);
        term.process(b"\x1b[?1049h\x1b[?1003;1006halt");
        let mut client = Parser::new(3, 12, SCROLLBACK);
        client.process(&decode(&term, CURSOR_VISIBLE | ALT_SCREEN));
        assert_eq!(client.screen().contents(), "alt");
        assert_eq!(
            client.screen().mouse_protocol_mode(),
            vt100::MouseProtocolMode::AnyMotion
        );
        client.process(b"\x1b[?1049l");
        assert_eq!(rows(&mut client), expected);
    }

    // agy clears everything and prints the conversation again.
    #[test]
    fn clearing_the_history_keeps_the_screen_and_modes() {
        let mut term = Terminal::new(12, 3);
        term.process(b"1\r\n2\r\n3\r\n4\r\n\x1b[?2004h\x1b[31mfive");
        let view = |term: &Terminal| {
            let raw = term.restore();
            let (head, _, screen) = split_history(&raw).unwrap();
            [head, screen].concat()
        };
        let before = view(&term);
        term.process(b"\x1b[3J");
        assert_eq!(view(&term), before);
        assert_eq!(term.capture(usize::MAX, false), "3\n4\nfive");
        term.process(b"\r\n6");
        assert_eq!(term.capture(usize::MAX, false), "3\n4\nfive\n6");
        // The alternate screen has no history of its own.
        term.process(b"\x1b[?1049h\x1b[3J\x1b[?1049l");
        assert_eq!(term.capture(usize::MAX, false), "3\n4\nfive\n6");
    }

    #[test]
    fn clearing_the_history_keeps_the_saved_cursor_and_margins() {
        let mut term = Terminal::new(12, 4);
        term.process(b"1\r\n2\r\n3\r\n4\r\n5\x1b[2;3H\x1b[31m\x1b7\x1b[m\x1b[4;1H\x1b[3J\x1b8red");
        assert_eq!(
            term.capture(usize::MAX, true),
            "2\x1b[m\n3\x1b[C\x1b[31mred\x1b[m\n4\x1b[m\n5\x1b[m"
        );
        assert_eq!(term.vt.screen().cursor_position(), (1, 5));

        // A fixed last row, as in programs with a status line.
        let mut term = Terminal::new(12, 4);
        term.process(b"1\r\n2\r\n3\r\n4\r\nstatus\x1b[1;3r\x1b[3J\x1b[3;1Ha\r\nb\r\nc");
        assert!(term.capture(4, false).ends_with("b\nc\nstatus"));
        term.process(b"\x1b[r\x1b[3J");
        assert_eq!(term.capture(usize::MAX, false).lines().count(), 4);
    }

    #[test]
    fn clearing_the_history_keeps_the_origin_mode() {
        // Does ED 3 drop the four rows above the screen?
        let clears = |modes: &[u8]| {
            let mut term = Terminal::new(12, 4);
            term.process(b"1\r\n2\r\n3\r\n4\r\n5\r\n6\r\n7\r\n8");
            term.process(modes);
            term.process(b"\x1b[3J");
            term.vt.screen_mut().set_scrollback(usize::MAX);
            term.vt.screen().scrollback() == 0
        };
        for on in [
            b"\x1b[?6h".as_slice(),
            b"\x1b[?25;6h",
            b"\x1b[?6h\x1b7\x1b[?6l\x1b8",
            b"\x1b[?6h\x1b7\x1b[?6l",
            b"\x1b[?6;1049h\x1b[?6l\x1b[?1049l",
        ] {
            assert!(!clears(on), "{}", on.escape_ascii());
        }
        for off in [
            b"".as_slice(),
            b"\x1b7\x1b[?6h\x1b8",
            b"\x1b[?1049;6h\x1b[?1049l",
            b"\x1b[?6h\x1b[?47h\x1b[?47;6l",
            b"\x1b[?6h\x1bc1\r\n2\r\n3\r\n4\r\n5\r\n6",
        ] {
            assert!(clears(off), "{}", off.escape_ascii());
        }
    }

    #[test]
    fn snapshot_restores_disabled_wrapping_after_the_history() {
        let mut term = Terminal::new(12, 3);
        term.process(b"a line that wraps\r\n1\r\n2\r\n3\x1b[?7l");
        let raw = term.restore();
        assert!(raw.ends_with(b"\x1b[?7l\x1b[?2026l"));
        let (head, ..) = split_history(&raw).unwrap();
        assert!(head.windows(5).any(|w| w == b"\x1b[?7h"));
        term.process(b"\x1b[!p");
        assert!(!term.restore().ends_with(b"\x1b[?7l\x1b[?2026l"));
    }

    #[test]
    fn history_from_other_sizes_keeps_one_row_per_row() {
        for (size, text, new) in [
            ((12, 3), "12345界7890\r\n2\r\n3\r\n4\r\n", (6, 3)),
            ((8, 3), "界\r\n2\r\n3\r\n4\r\n", (1, 3)),
            ((12, 4), "x界界界界界界界\r\n1\r\n2\r\n3\r\n4\r\n", (12, 4)),
            ((8, 3), "12345678界\r\n2\r\n3\r\n4\r\n", (9, 3)),
            ((4, 4), "abcdef\r\n1\r\n2\r\n3\r\n4\r\n", (4, 1)),
            ((4, 4), "abcdef\r\n1\r\n2\r\n3\r\n4\r\n", (2, 2)),
        ] {
            let mut term = Terminal::new(size.0, size.1);
            term.process(text.as_bytes());
            term.resize(new.0, new.1);
            let mut client = Parser::new(new.1, new.0, SCROLLBACK);
            client.process(&term.restore());
            assert_eq!(
                rows(&mut client).len(),
                rows(&mut term.vt).len(),
                "{text:?} {new:?}"
            );
        }
    }

    #[test]
    fn two_dense_screens_leave_no_room_for_the_history() {
        // Fill both screens up to just below the limit in `paint`.
        let limit = (MAX_PAYLOAD_LEN - 1024) / 2;
        let cells = |count: usize| {
            let mut raw = b"\x1b[m\x1b[H\x1b[2J".to_vec();
            for i in 0..count {
                write!(raw, "\x1b[38;2;{};123;192mA", 100 + i % 2).unwrap();
            }
            raw
        };
        let size = |count: usize| {
            let mut term = Terminal::new(512, 512);
            term.process(&cells(count));
            term.vt.screen().contents_formatted().len()
        };
        let (mut low, mut high) = (1000, 512 * 512);
        while high - low > 1 {
            let middle = usize::midpoint(low, high);
            if size(middle) <= limit {
                low = middle;
            } else {
                high = middle;
            }
        }
        assert!(limit - size(low) < 40);
        let mut term = Terminal::new(512, 512);
        term.process(&b"history\r\n".repeat(600));
        term.process(&cells(low));
        term.process(b"\x1b[?47h");
        term.process(&cells(low));
        let raw = decode(&term, CURSOR_VISIBLE | ALT_SCREEN);
        assert!(raw.len() <= MAX_PAYLOAD_LEN);
        assert!(raw.len() > MAX_PAYLOAD_LEN - 1024, "both screens are dense");
    }

    #[test]
    fn long_history_keeps_its_newest_rows_within_the_limit() {
        let mut term = Terminal::new(512, 512);
        let row = b"\x1b[38;2;100;123;192mA\x1b[38;2;112;123;192mB".repeat(250);
        for i in 0..2512 {
            term.process(&row);
            term.process(format!("\x1b[m{i}\r\n").as_bytes());
        }
        let raw = decode(&term, CURSOR_VISIBLE);
        let (_, history, _) = split_history(&raw).unwrap();
        assert!((HISTORY_LIMIT / 2..HISTORY_LIMIT + 1024).contains(&history.len()));
        let mut client = Parser::new(512, 512, SCROLLBACK);
        client.process(&raw);
        let (own, restored) = (rows(&mut term.vt), rows(&mut client));
        assert!(restored.len() > 600);
        // The screen itself is too dense to keep all its colours.
        let above = own.len() - 512;
        assert!(restored[..restored.len() - 512] == own[own.len() - restored.len()..above]);
    }
}
