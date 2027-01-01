//! No test leaves a program behind, however it ends.
//!
//! A shim outlives the daemon that has started it, and a program can outlive its
//! shim. So a test that fails half way or is killed would leave both, for days.

use std::{
    io::{Read, Write},
    ops::Deref,
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, Stdio},
};

use tempfile::TempDir;

/// Ends whatever has to do with the folder of a test, once nobody holds this any
/// more. It is a process of its own, so that also happens if the test is killed.
pub struct Guard(Child);

/// Who has the folder in its environment, in its command or as its own folder. A
/// program can change one of them, but none that a test uses changes all. This
/// script gets the name from its input, or it would find itself.
const SCRIPT: &str = r#"
# If the test has been killed, nobody reads what this says.
trap '' PIPE
read -r name || exit 0
read -r end
found() {
    if [ -e /proc/self/environ ]; then
        printf '%s\n' "$name" | grep -alF -f - /proc/[0-9]*/environ /proc/[0-9]*/cmdline | cut -d/ -f3
        ls -l /proc/[0-9]*/cwd | while read -r line; do
            case $line in *" -> "*"$name"*) line=${line#*/proc/}; echo "${line%%/*}" ;; esac
        done
    else
        ps -axEww -o pid=,command= | while read -r pid command; do
            case $command in *"$name"*) echo "$pid" ;; esac
        done
        # The environment of a program of the system is not shown.
        lsof -nP -a -u "$(id -u)" -d cwd -Fpn | while read -r line; do
            case $line in p*) pid=${line#p} ;; n*"$name"*) echo "$pid" ;; esac
        done
    fi 2> /dev/null | sort -un
}
n=0
# What the test has ended itself may need a moment.
[ "$end" = over ] && while [ $n -lt 50 ] && [ "$(found)" ]; do sleep 0.1; n=$((n + 1)); done
n=0
while pids=$(found); [ "$pids" ] && [ $n -lt 50 ]; do
    for pid in $pids; do
        [ $n = 0 ] && args=$(ps -ww -o args= -p "$pid" | cut -c1-200)
        kill -KILL "$pid" 2> /dev/null
        [ $n = 0 ] && echo "$pid $args" 2> /dev/null
    done
    sleep 0.1
    n=$((n + 1))
done
"#;

impl Guard {
    pub fn of(dir: &Path) -> Self {
        let mut guard = Command::new("/bin/sh")
            .args(["-c", SCRIPT])
            .current_dir("/")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // Whoever kills the group of the test does not mean this one.
            .process_group(0)
            .spawn()
            .unwrap();
        // The last part alone: macOS has two names for the folder above.
        let name = dir.file_name().unwrap().to_str().unwrap();
        writeln!(guard.stdin.as_mut().unwrap(), "/{name}").unwrap();
        Self(guard)
    }

    /// What was left and has been ended now.
    fn end(&mut self, waits: bool) -> String {
        let mut left = String::new();
        if let Some(mut input) = self.0.stdin.take() {
            if waits {
                let _ = input.write_all(b"over\n");
            }
            drop(input);
            let _ = self.0.stdout.take().unwrap().read_to_string(&mut left);
            let _ = self.0.wait();
        }
        left
    }

    /// As if the test had been killed: nobody reads from the guard either.
    #[allow(dead_code)]
    pub fn left_alone(mut self) {
        drop(self.0.stdout.take());
        drop(self.0.stdin.take());
        self.0.wait().unwrap();
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let is_failing = std::thread::panicking();
        let left = self.end(!is_failing);
        assert!(is_failing || left.is_empty(), "the test has left\n{left}");
    }
}

/// The folder of a test, with its guard.
pub struct TestDir {
    // Before the folder, which is gone after that.
    _guard: Guard,
    dir: TempDir,
}

impl TestDir {
    pub fn new(dir: TempDir) -> Self {
        let _guard = Guard::of(dir.path());
        Self { _guard, dir }
    }
}

impl Deref for TestDir {
    type Target = TempDir;

    fn deref(&self) -> &TempDir {
        &self.dir
    }
}

#[allow(dead_code)]
pub fn tempdir() -> TestDir {
    TestDir::new(tempfile::tempdir().unwrap())
}
