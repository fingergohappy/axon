use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    io::Write,
    os::unix::fs::MetadataExt,
    path::PathBuf,
};

use axon_proto::auth::sha256_hex;

use super::*;

thread_local! {
    static STEP: Cell<usize> = const { Cell::new(0) };
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
}
type Hook = Box<dyn FnMut(usize) -> Result<(), Errno>>;

/// Before and after each exchange of this thread.
pub(super) fn step() -> Result<(), Errno> {
    let step = STEP.replace(STEP.get() + 1);
    HOOK.with_borrow_mut(|hook| hook.as_mut().map_or(Ok(()), |hook| hook(step)))
}

fn during(hook: impl FnMut(usize) -> Result<(), Errno> + 'static) {
    STEP.set(0);
    HOOK.set(Some(Box::new(hook)));
}

struct Place {
    folder: tempfile::TempDir,
    path: PathBuf,
}

fn place(text: &str) -> Place {
    HOOK.set(None);
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("a.md");
    std::fs::write(&path, text).unwrap();
    Place { folder, path }
}

impl Place {
    /// "mine" is to take the place of this version.
    fn replace(&self, version: Option<&str>) -> Result<File, Refusal> {
        let dir = File::open(self.folder.path()).unwrap();
        let file = File::open(&self.path).unwrap();
        let old = Old {
            dir: &dir,
            folder: self.folder.path(),
            name: OsStr::new("a.md"),
            seen: fs::fstat(&file).unwrap(),
            file: &file,
            version,
            max: 100,
        };
        replace(&old, &sha256_hex("mine"), |f| f.write_all(b"mine"))
    }

    /// Everything, so that no draft and no text stays unnoticed.
    fn all(&self) -> BTreeMap<String, String> {
        let entries = std::fs::read_dir(self.folder.path()).unwrap();
        entries
            .map(|e| {
                let path = e.unwrap().path();
                let name = path.file_name().unwrap().to_str().unwrap().to_owned();
                (name, std::fs::read_to_string(path).unwrap())
            })
            .collect()
    }
}

/// By a new file, as most editors do it.
fn put(path: &Path, text: &str) {
    let new = path.with_file_name("new");
    std::fs::write(&new, text).unwrap();
    std::fs::rename(new, path).unwrap();
}

/// The last look at the file was fine, and then it changed.
#[test]
fn a_change_at_the_last_moment_is_put_back() {
    let one = sha256_hex("one");
    for (theirs, by_rename, version) in [
        ("theirs", false, Some(one.as_str())),
        (&"x".repeat(101), false, Some(&one)),
        // Another file, though with the same text.
        ("one", true, Some(&one)),
        ("theirs", true, None),
    ] {
        let place = place("one");
        let (path, text) = (place.path.clone(), theirs.to_owned());
        during(move |step| {
            match (step, by_rename) {
                (0, true) => put(&path, &text),
                (0, false) => std::fs::write(&path, &text).unwrap(),
                _ => (),
            }
            Ok(())
        });
        let result = place.replace(version);
        assert!(matches!(result, Err(Refusal::Changed(_))), "{result:?}");
        let expected = BTreeMap::from([("a.md".to_owned(), theirs.to_owned())]);
        assert_eq!(place.all(), expected);
    }
}

/// Two others write at the worst moments. Both texts must be there at the end.
#[test]
fn nobody_loses_what_he_writes_meanwhile() {
    let one = sha256_hex("one");
    // The first writes before the exchange, the second after it or after the
    // way back, into the new file or in place of it.
    for (second, by_rename) in [(1, false), (1, true), (2, false), (2, true), (3, false)] {
        let place = place("one");
        let path = place.path.clone();
        let mut taken = None;
        during(move |step| {
            if step == 0 {
                put(&path, "first");
            }
            if step == 1 {
                taken = Some(File::options().write(true).open(&path).unwrap());
            }
            if step == second {
                match by_rename {
                    true => put(&path, "second"),
                    // It opened the new file while that was in the place.
                    false => {
                        let mut file = taken.take().unwrap();
                        file.set_len(0).unwrap();
                        file.write_all(b"second").unwrap();
                    }
                }
            }
            Ok(())
        });
        let result = place.replace(Some(&one));
        let all = place.all();
        let case = format!("{second} {by_rename}: {result:?} {all:?}");
        let mut texts: Vec<_> = all.values().map(String::as_str).collect();
        texts.sort();
        assert_eq!(texts, ["first", "second"], "{case}");
        let Err(Refusal::Kept { version, name }) = result else {
            panic!("{case}");
        };
        assert_eq!(version, sha256_hex(&all["a.md"]), "{case}");
        assert_ne!(name, "a.md");
        // Whoever uses the file by now goes on with what he sees.
        if second == 1 {
            assert_eq!(all["a.md"], "second", "{case}");
        }
        assert!(
            name.starts_with("a (axon ") && name.ends_with(").md"),
            "{case}"
        );
        assert!(all.contains_key(&name), "{case}");
    }
}

#[test]
fn without_a_safe_way_nothing_is_replaced() {
    let place = place("one");
    during(|_| Err(Errno::INVAL));
    for version in [Some(sha256_hex("one")), None] {
        let result = place.replace(version.as_deref());
        assert!(
            matches!(&result, Err(Refusal::NotWritable(why)) if why.contains("safely")),
            "{result:?}"
        );
        assert_eq!(place.all().values().collect::<Vec<_>>(), ["one"]);
    }
}

#[test]
fn a_file_that_goes_away_is_a_change() {
    let place = place("one");
    let dir = File::open(place.folder.path()).unwrap();
    let file = File::open(&place.path).unwrap();
    std::fs::remove_file(&place.path).unwrap();
    // The link count of a deleted file is 0, and it is no other link either.
    let old = Old {
        dir: &dir,
        folder: place.folder.path(),
        name: OsStr::new("a.md"),
        seen: fs::fstat(&file).unwrap(),
        file: &file,
        version: None,
        max: 100,
    };
    let gone = replace(&old, "", |_| Ok(()));
    assert!(
        matches!(&gone, Err(Refusal::Changed(v)) if v.is_empty()),
        "{gone:?}"
    );
}

#[test]
fn a_new_file_never_replaces_one() {
    let place = place("");
    std::fs::remove_file(&place.path).unwrap();
    let dir = File::open(place.folder.path()).unwrap();
    let target = (&dir, place.folder.path(), OsStr::new("a.md"));
    let made = create(target, "", 100, |file| {
        file.write_all(b"mine")?;
        std::fs::write(&place.path, "theirs")
    });
    assert!(matches!(made, Err(Refusal::Changed(v)) if v == sha256_hex("theirs")));
    assert_eq!(place.all()["a.md"], "theirs");
    std::fs::remove_file(&place.path).unwrap();
    create(target, "", 100, |f| f.write_all(b"mine")).unwrap();
    assert_eq!(place.all()["a.md"], "mine");
    assert_eq!(place.all().len(), 1);
}

/// Axon is killed at some moment, and starts again.
#[test]
fn the_next_start_clears_up() {
    let old = "one";
    // What is under both names at that moment, by text and whether it is the
    // new file, and what has to be there afterwards.
    let cases = [
        // Half of the text is written.
        ("one", ("mi", true), false, vec!["one"]),
        ("one", ("mine", true), true, vec!["one"]),
        // It has taken the place, and the old one is left.
        ("mine", ("one", false), true, vec!["mine"]),
        // Without the last note, as after a power failure.
        ("mine", ("one", false), false, vec!["mine"]),
        // Somebody wrote before the exchange.
        ("mine", ("theirs", false), true, vec!["theirs"]),
        // And another one after it.
        ("other", ("theirs", false), true, vec!["other", "theirs"]),
        // It was put back, but somebody had written into the new one.
        ("theirs", ("other", true), true, vec!["other", "theirs"]),
    ];
    for (at_name, (at_draft, is_new), is_ready, expected) in cases {
        let place = place("");
        let draft = place.folder.path().join(".axon-x.tmp");
        let journal = tempfile::tempdir().unwrap();
        std::fs::write(&place.path, at_name).unwrap();
        std::fs::write(&draft, at_draft).unwrap();
        let id = |path: &Path| path.metadata().unwrap().ino();
        let (new, other) = match is_new {
            true => (id(&draft), id(&place.path)),
            false => (id(&place.path), id(&draft)),
        };
        let note = Note {
            folder: place.folder.path().into(),
            folder_id: id(place.folder.path()),
            name: "a.md".into(),
            draft: ".axon-x.tmp".into(),
            draft_id: new,
            old_id: Some(other),
            base: Some(sha256_hex(old)),
            new: sha256_hex("mine"),
            max: 100,
        };
        let entry = Entry::write_to(journal.path(), &note).unwrap();
        if is_ready {
            entry.complete().unwrap();
        }
        std::mem::forget(entry);
        let file = std::fs::read_dir(journal.path()).unwrap().next();
        let file = std::fs::read_to_string(file.unwrap().unwrap().path()).unwrap();
        assert!(!file.contains("mine") && !file.contains("theirs"), "{file}");

        journal::clear_up(journal.path());
        let all = place.all();
        let mut texts: Vec<_> = all.values().map(String::as_str).collect();
        texts.sort();
        assert_eq!(texts, expected, "{all:?}");
        if at_name == "other" {
            assert_eq!(all["a.md"], "other");
        }
        assert!(all.keys().all(|name| !name.starts_with('.')), "{all:?}");
        assert_eq!(std::fs::read_dir(journal.path()).unwrap().count(), 0);
    }
}

#[test]
fn a_disk_that_is_away_is_waited_for() {
    let place = place("one");
    let journal = tempfile::tempdir().unwrap();
    let away = place.folder.path().join("away");
    let back = place.folder.path().join("back");
    std::fs::create_dir(&back).unwrap();
    std::fs::write(back.join(".axon-x.tmp"), "mi").unwrap();
    let id = |path: &Path| path.metadata().unwrap().ino();
    let note = Note {
        folder: away.clone().into(),
        folder_id: id(&back),
        name: "a.md".into(),
        draft: ".axon-x.tmp".into(),
        draft_id: id(&back.join(".axon-x.tmp")),
        old_id: None,
        base: None,
        new: sha256_hex("mine"),
        max: 100,
    };
    std::mem::forget(Entry::write_to(journal.path(), &note).unwrap());
    // Cut off by a power failure.
    std::fs::write(journal.path().join("x.json"), "{\"fold").unwrap();
    let left = || std::fs::read_dir(journal.path()).unwrap().count();
    journal::clear_up(journal.path());
    assert_eq!(left(), 1);
    std::fs::rename(back, &away).unwrap();
    journal::clear_up(journal.path());
    assert_eq!(left(), 0);
    assert_eq!(std::fs::read_dir(away).unwrap().count(), 0);
}

#[test]
#[cfg(target_os = "macos")]
fn what_the_finder_hides_stays_hidden() {
    use std::os::macos::fs::MetadataExt;
    let place = place("one");
    let hide = std::process::Command::new("/usr/bin/chflags")
        .arg("hidden")
        .arg(&place.path)
        .status();
    assert!(hide.unwrap().success());
    place.replace(None).unwrap();
    assert_eq!(place.all()["a.md"], "mine");
    let flags = place.path.metadata().unwrap().st_flags();
    assert_ne!(flags & libc::UF_HIDDEN, 0);
}
