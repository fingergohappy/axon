//! What was made of files that are looked at every second and seldom change.

use std::{
    collections::BTreeMap,
    fs::{self, File, Metadata},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axon_proto::language::{Language, current};
use serde_json::Value;

/// A file that has just changed can change again without a trace in its times.
const SETTLED: Duration = Duration::from_secs(2);

/// Which file it is and when it was written. A link stands for its target.
#[derive(PartialEq)]
struct Stamp {
    file: (u64, u64),
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Stamp {
    fn new(m: &Metadata) -> Self {
        Self {
            file: (m.dev(), m.ino()),
            len: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        }
    }

    fn of(path: &Path) -> Option<Self> {
        Some(Self::new(&fs::metadata(path).ok()?))
    }

    fn is_older_than(&self, age: Duration) -> bool {
        let (secs, nanos) = self.changed;
        let changed = UNIX_EPOCH + Duration::new(secs.max(0) as u64, nanos as u32);
        // The clock may have been set back.
        let since = SystemTime::now().duration_since(changed);
        since.is_ok_and(|since| since >= age)
    }
}

type Stamps = Vec<(PathBuf, Option<Stamp>)>;

/// By the directory of an agent, of which there are only a few.
pub(crate) struct Kept<T> {
    settled: Duration,
    made: Mutex<BTreeMap<PathBuf, (Language, Stamps, T)>>,
}

impl<T: Clone> Kept<T> {
    pub(crate) const fn new() -> Self {
        Self {
            settled: SETTLED,
            made: Mutex::new(BTreeMap::new()),
        }
    }

    /// `make` gets the content of each file, which is null if it cannot be read.
    pub(crate) fn get(
        &self,
        dir: &Path,
        files: &[PathBuf],
        make: impl FnOnce(Vec<Value>) -> T,
    ) -> T {
        self.get_by(dir, files, read_json, make)
    }

    fn get_by(
        &self,
        dir: &Path,
        files: &[PathBuf],
        read: impl Fn(&Path) -> (Option<Stamp>, Option<Value>),
        make: impl FnOnce(Vec<Value>) -> T,
    ) -> T {
        let language = current();
        // Before they are read: what changes meanwhile is read again.
        let stamps: Stamps = files.iter().map(|f| (f.clone(), Stamp::of(f))).collect();
        if let Some((of, last, made)) = self.made.lock().unwrap().get(dir)
            && *of == language
            && *last == stamps
        {
            return made.clone();
        }
        let mut is_certain = true;
        let content = |(path, seen): &(PathBuf, Option<Stamp>)| {
            let (opened, content) = read(path);
            // Another one can be there for a moment, and then the first one again.
            is_certain &= opened == *seen
                && content.is_some()
                && seen.as_ref().is_none_or(|s| s.is_older_than(self.settled));
            content.unwrap_or_default()
        };
        let contents = stamps.iter().map(content).collect();
        let made = make(contents);
        let mut kept = self.made.lock().unwrap();
        if is_certain {
            kept.insert(dir.into(), (language, stamps, made.clone()));
        } else {
            kept.remove(dir);
        }
        made
    }
}

/// Which file was read, if there was one, and what is in it. None if that is no whole
/// JSON: it may be written just now.
fn read_json(path: &Path) -> (Option<Stamp>, Option<Value>) {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return (None, Some(Value::Null)),
        Err(_) => return (None, None),
    };
    let mut raw = Vec::new();
    let read = file.read_to_end(&mut raw).ok();
    // Afterwards, so that it also tells of a change in between.
    let stamp = file.metadata().ok().map(|m| Stamp::new(&m));
    (stamp, read.and_then(|_| serde_json::from_slice(&raw).ok()))
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, os::unix::fs::symlink};

    use super::*;

    fn keeping<T: Clone>(settled: Duration) -> Kept<T> {
        Kept {
            settled,
            ..Kept::new()
        }
    }

    /// Long enough for another time of the file.
    fn write(path: &Path, text: &str) {
        std::thread::sleep(Duration::from_millis(30));
        fs::write(path, text).unwrap();
    }

    #[test]
    fn a_file_is_read_again_only_if_it_is_another() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let files = [path.clone()];
        let kept = keeping(Duration::ZERO);
        let reads = Cell::new(0);
        // The number of reads for three looks, all of which see the same.
        let thrice = |expected: Option<i64>| {
            let before = reads.get();
            for _ in 0..3 {
                let seen = kept.get(dir.path(), &files, |read| {
                    reads.set(reads.get() + 1);
                    read[0]["n"].as_i64()
                });
                assert_eq!(seen, expected);
            }
            reads.get() - before
        };

        assert_eq!(thrice(None), 1, "there is none");
        write(&path, r#"{"n":1}"#);
        assert_eq!(thrice(Some(1)), 1);
        // As long as before, and in the same file.
        write(&path, r#"{"n":2}"#);
        assert_eq!(thrice(Some(2)), 1);
        write(&path, r#"{"n":"#);
        assert_eq!(thrice(None), 3, "only half of it is written");
        write(&path, r#"{"n":3}"#);
        assert_eq!(thrice(Some(3)), 1);
        fs::remove_file(&path).unwrap();
        assert_eq!(thrice(None), 1, "it is gone");
        write(&path, r#"{"n":3}"#);
        assert_eq!(thrice(Some(3)), 1, "it is back");

        // Behind a link, which itself stays as it is, and which is then another.
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        write(&a, r#"{"n":4}"#);
        write(&b, r#"{"n":5}"#);
        fs::remove_file(&path).unwrap();
        symlink(&a, &path).unwrap();
        assert_eq!(thrice(Some(4)), 1);
        write(&a, r#"{"n":6}"#);
        assert_eq!(thrice(Some(6)), 1);
        fs::remove_file(&path).unwrap();
        symlink(&b, &path).unwrap();
        assert_eq!(thrice(Some(5)), 1);
        fs::remove_file(&b).unwrap();
        assert_eq!(thrice(None), 1, "it leads nowhere");
    }

    #[test]
    fn a_file_that_has_just_changed_is_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let files = [dir.path().join("settings.json")];
        fs::write(&files[0], "1").unwrap();
        let kept = keeping(Duration::from_secs(3600));
        for text in ["1", "2", "3"] {
            fs::write(&files[0], text).unwrap();
            let seen = kept.get(dir.path(), &files, |read| read[0].to_string());
            assert_eq!(seen, text);
        }
        assert!(kept.made.lock().unwrap().is_empty());
    }

    #[test]
    fn a_file_that_was_another_for_a_moment_is_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        write(&at("a"), "1");
        write(&at("b"), "2");
        let link = |to: Option<&str>| {
            let _ = fs::remove_file(at("settings.json"));
            if let Some(to) = to {
                symlink(at(to), at("settings.json")).unwrap();
            }
        };
        let (a, b) = (Some("a"), Some("b"));
        for (always, meanwhile, content) in [
            (a, a, Value::from(1)),
            (a, b, Value::from(2)),
            (a, None, Value::Null),
            (None, b, Value::from(2)),
        ] {
            link(always);
            let kept = keeping(Duration::ZERO);
            let read = |path: &Path| {
                link(meanwhile);
                let read = read_json(path);
                link(always);
                read
            };
            let seen = kept.get_by(dir.path(), &[at("settings.json")], read, |mut read| {
                read.remove(0)
            });
            assert_eq!(seen, content);
            let is_kept = !kept.made.lock().unwrap().is_empty();
            assert_eq!(is_kept, always == meanwhile, "{always:?} {meanwhile:?}");
        }
    }

    #[test]
    fn another_language_or_another_list_of_files_is_something_else() {
        use axon_proto::language;
        let dir = tempfile::tempdir().unwrap();
        let files = [dir.path().join("a"), dir.path().join("b")];
        for file in &files {
            fs::write(file, "{}").unwrap();
        }
        let kept = keeping(Duration::ZERO);
        let made = Cell::new(0);
        let look = |files: &[PathBuf]| {
            kept.get(dir.path(), files, |_| {
                made.set(made.get() + 1);
                made.get()
            })
        };
        assert_eq!((look(&files), look(&files)), (1, 1));
        assert_eq!((look(&files[..1]), look(&files[..1])), (2, 2));
        let other = match language::current() {
            Language::En => Language::Zh,
            Language::Zh => Language::En,
        };
        assert_eq!(language::with(other, || look(&files[..1])), 3);
    }
}
