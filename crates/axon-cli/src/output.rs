//! Shadows `print!` and `println!` for the whole crate.
//!
//! The std macros panic when the reader of stdout is gone, and release builds
//! abort on panic, so `axon panes | head -1` could dump core. SIGPIPE stays
//! ignored: socket writes depend on getting `BrokenPipe` back as an error.
use std::{fmt, io, io::Write, process};

/// What a shell reports for a tool killed by SIGPIPE.
const BROKEN_PIPE_STATUS: i32 = 128 + 13;

pub(crate) fn write(args: fmt::Arguments<'_>) {
    match io::stdout().write_fmt(args) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::BrokenPipe => process::exit(BROKEN_PIPE_STATUS),
        Err(err) => panic!("failed printing to stdout: {err}"),
    }
}

macro_rules! print {
    ($($arg:tt)*) => { $crate::output::write(::std::format_args!($($arg)*)) };
}

macro_rules! println {
    () => { $crate::output::write(::std::format_args!("\n")) };
    ($($arg:tt)*) => {
        $crate::output::write(::std::format_args!("{}\n", ::std::format_args!($($arg)*)))
    };
}
