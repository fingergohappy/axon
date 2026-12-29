use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    io::Write,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::PathBuf,
};

use axon_proto::auth::sha256_hex;

use super::*;

thread_local! {
    static STEP: Cell<usize> = const { Cell::new(0) };
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    static JOURNAL: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    /// What a power failure leaves: the length of each file, by its number.
    static ON_DISK: RefCell<BTreeMap<u64, u64>> = const { RefCell::new(BTreeMap::new()) };
    static IS_DISK_BROKEN: Cell<bool> = const { Cell::new(false) };
}
type Hook = Box<dyn FnMut(usize) -> Result<(), Errno>>;

/// The one of the daemon, only for this thread.
pub(super) fn journal() -> Option<PathBuf> {
    JOURNAL.with_borrow(Clone::clone)
}

/// A folder that cannot be written to the disk is what the caller must notice.
pub(super) fn to_disk(file: &File) -> std::io::Result<()> {
    let meta = file.metadata()?;
    if IS_DISK_BROKEN.get() && meta.is_dir() {
        return Err(Errno::IO.into());
    }
    ON_DISK.with_borrow_mut(|all| all.insert(meta.ino(), meta.len()));
    Ok(())
}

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

/// The same as above, but the power fails at some moment. Of the journal, only
/// what was written to the disk is there afterwards.
#[test]
fn a_power_failure_takes_no_text_of_others() {
    let one = sha256_hex("one");
    for (second, failure) in [(1, 1), (2, 2), (2, 3), (3, 3)] {
        let place = place("one");
        let folder = tempfile::tempdir().unwrap();
        JOURNAL.set(Some(folder.path().into()));
        let (path, journal) = (place.path.clone(), folder.path().to_owned());
        let mut taken = None;
        let left = std::rc::Rc::new(Cell::new(0));
        let count = left.clone();
        during(move |step| {
            if step == 0 {
                put(&path, "first");
            }
            if step == 1 {
                taken = Some(File::options().write(true).open(&path).unwrap());
            }
            if step == second {
                let mut file = taken.take().unwrap();
                file.set_len(0).unwrap();
                file.write_all(b"second").unwrap();
            }
            if step == failure {
                for entry in std::fs::read_dir(&journal).unwrap() {
                    let file = File::options().write(true).open(entry.unwrap().path());
                    let file = file.unwrap();
                    let ino = file.metadata().unwrap().ino();
                    let length = ON_DISK.with_borrow(|all| all.get(&ino).copied());
                    file.set_len(length.unwrap_or(0)).unwrap();
                    count.set(count.get() + 1);
                }
                journal::clear_up(&journal);
                let texts = std::fs::read_dir(path.parent().unwrap()).unwrap();
                let texts = texts.map(|e| std::fs::read_to_string(e.unwrap().path()).unwrap());
                let mut texts: Vec<_> = texts.collect();
                texts.sort();
                assert_eq!(texts, ["first", "second"], "{second} {failure}");
            }
            Ok(())
        });
        let _ = place.replace(Some(&one));
        JOURNAL.set(None);
        HOOK.set(None);
        assert_eq!(left.get(), 1, "{second} {failure}");
    }
}

/// What the start finds in its way, and has to try again later.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Trouble {
    None,
    ReadOnly,
    Disk,
    Exchange,
}

/// Axon is killed at some moment, and starts again.
#[test]
fn the_next_start_clears_up() {
    let old = "one";
    // What is under both names at that moment, by text and whether it is the
    // new file, the last note, and what has to be there afterwards.
    let cases = [
        // Half of the text is written.
        ("one", ("mi", true), "", vec!["one"]),
        ("one", ("mine", true), "ready", vec!["one"]),
        // It has taken the place, and the old one is left.
        ("mine", ("one", false), "ready", vec!["mine"]),
        ("mine", ("one", false), "", vec!["mine"]),
        // Somebody wrote before the exchange.
        ("mine", ("theirs", false), "ready", vec!["theirs"]),
        // And another one after it.
        ("other", ("theirs", false), "ready", vec!["other", "theirs"]),
        // It was put back, but somebody had written into the new one.
        ("theirs", ("other", true), "ready", vec!["other", "theirs"]),
        // Nobody knows how far it was.
        ("theirs", ("other", true), "rea", vec!["other", "theirs"]),
        ("theirs", ("other", true), "\0\0", vec!["other", "theirs"]),
    ];
    let troubles = [
        Trouble::None,
        Trouble::ReadOnly,
        Trouble::Disk,
        Trouble::Exchange,
    ];
    for (trouble, case) in troubles
        .iter()
        .flat_map(|t| cases.iter().map(move |c| (*t, c)))
    {
        let (at_name, (at_draft, is_new), last, expected) = case;
        let case = format!("{trouble:?} {case:?}");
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
        std::mem::forget(Entry::write_to(journal.path(), &note).unwrap());
        let file = std::fs::read_dir(journal.path()).unwrap().next();
        let file = file.unwrap().unwrap().path();
        let mut text = std::fs::read_to_string(&file).unwrap();
        assert!(!text.contains("mine") && !text.contains("theirs"), "{text}");
        text.push_str(last);
        std::fs::write(&file, text).unwrap();

        let left = || std::fs::read_dir(journal.path()).unwrap().count();
        let allow = |mode| {
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(place.folder.path(), mode).unwrap();
        };
        match trouble {
            Trouble::None => (),
            Trouble::ReadOnly => allow(0o500),
            Trouble::Disk => IS_DISK_BROKEN.set(true),
            Trouble::Exchange => during(|_| Err(Errno::IO)),
        }
        if trouble != Trouble::None {
            journal::clear_up(journal.path());
            let texts: Vec<_> = place.all().into_values().collect();
            assert!(
                expected.iter().all(|t| texts.iter().any(|a| a == t)),
                "{case}: {texts:?}"
            );
            if trouble != Trouble::Exchange {
                assert_eq!(left(), 1, "{case}");
            }
        }
        allow(0o700);
        IS_DISK_BROKEN.set(false);
        HOOK.set(None);

        journal::clear_up(journal.path());
        let all = place.all();
        let mut texts: Vec<_> = all.values().map(String::as_str).collect();
        texts.sort();
        assert_eq!(&texts, expected, "{case}: {all:?}");
        if *at_name == "other" {
            assert_eq!(all["a.md"], "other");
        }
        assert!(
            all.keys().all(|name| !name.starts_with('.')),
            "{case}: {all:?}"
        );
        assert_eq!(left(), 0, "{case}");
    }
}

/// The file is there, but nobody knows whether that would survive.
#[test]
fn what_is_not_on_the_disk_is_looked_at_again() {
    let place = place("one");
    let folder = tempfile::tempdir().unwrap();
    let left = || std::fs::read_dir(folder.path()).unwrap().count();
    JOURNAL.set(Some(folder.path().into()));
    during(|step| {
        IS_DISK_BROKEN.set(step == 1);
        Ok(())
    });
    let done = place.replace(None);
    IS_DISK_BROKEN.set(false);
    JOURNAL.set(None);
    HOOK.set(None);
    done.unwrap();
    assert_eq!(place.all()["a.md"], "mine");
    assert_eq!(left(), 1);
    journal::clear_up(folder.path());
    assert_eq!((left(), place.all().len()), (0, 1));
}

/// There is no room for more in the name.
#[test]
fn a_long_name_is_kept_too() {
    let name = format!("{}.md", "x".repeat(250));
    let folder = tempfile::tempdir().unwrap();
    std::fs::write(folder.path().join(".axon-x.tmp"), "theirs").unwrap();
    let note = Note {
        folder: folder.path().into(),
        folder_id: 0,
        name: name.into(),
        draft: ".axon-x.tmp".into(),
        draft_id: 0,
        old_id: None,
        base: None,
        new: String::new(),
        max: 100,
    };
    let kept = keep(&File::open(folder.path()).unwrap(), &note).unwrap();
    assert!(kept.starts_with("axon ") && kept.ends_with(".md"), "{kept}");
    assert_eq!(std::fs::read(folder.path().join(kept)).unwrap(), b"theirs");
}

#[test]
fn a_journal_that_cannot_be_read_stays() {
    let journal = tempfile::tempdir().unwrap();
    let file = journal.path().join("x.json");
    std::fs::write(&file, "{}").unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).unwrap();
    journal::clear_up(journal.path());
    assert!(file.exists());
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
    // The empty folder that it is usually mounted on.
    std::fs::create_dir(&away).unwrap();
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
