//! Resolve every component relative to an open directory descriptor. Never
//! reopen a document via its absolute name or truncate an existing inode.
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
};

use axon_proto::auth::sha256_hex;
use rustix::{
    fs::{self, AtFlags, FileType, Mode, OFlags, RenameFlags},
    io::Errno,
};
use uuid::Uuid;

use super::check_size;
use crate::{Error, Result};

const DIR: &str = "docs/tmux-channel";
const CHANGED: Error = Error::Conflict("channel document changed externally");

pub(super) struct Workspace {
    root: PathBuf,
    dir: File,
}

enum Scope<'a> {
    Confined {
        root: &'a Workspace,
        sub_rel: PathBuf,
    },
    Unrestricted {
        parent_path: PathBuf,
    },
}

pub(super) struct Document<'a> {
    scope: Scope<'a>,
    dir: File,
    name: String,
}

pub(super) struct Disk {
    pub text: String,
    pub stamp: String,
}

fn same_dir(a: &File, b: &File) -> io::Result<bool> {
    let a = a.metadata()?;
    let b = b.metadata()?;
    Ok(a.dev() == b.dev() && a.ino() == b.ino())
}

fn walk(mut dir: File, path: &Path, create: bool) -> Result<File> {
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::RDONLY;
    for component in path.components() {
        let Component::Normal(name) = component else {
            return Err(Error::Forbidden);
        };
        let fd = match fs::openat(&dir, name, flags, Mode::empty()) {
            Err(Errno::NOENT) if create => {
                match fs::mkdirat(&dir, name, Mode::RWXU) {
                    Ok(()) => dir.sync_all()?,
                    Err(Errno::EXIST) => (),
                    Err(e) => return Err(io::Error::from(e).into()),
                }
                fs::openat(&dir, name, flags, Mode::empty())
            }
            result => result,
        };
        dir = File::from(fd.map_err(io::Error::from)?);
    }
    Ok(dir)
}

fn open_root(path: &Path) -> Result<File> {
    walk(
        File::open("/")?,
        path.strip_prefix("/").map_err(|_| Error::Forbidden)?,
        false,
    )
}

impl Workspace {
    pub(super) fn new(path: &str) -> Result<Self> {
        let root: PathBuf = Path::new(path).components().collect();
        let dir = open_root(&root)?;
        Ok(Self { root, dir })
    }

    fn channel_dir_in(&self, sub_rel: &Path, create: bool) -> Result<File> {
        if !same_dir(&open_root(&self.root)?, &self.dir)? {
            return Err(Error::Forbidden);
        }
        let base = if sub_rel.as_os_str().is_empty() {
            self.dir.try_clone()?
        } else {
            walk(self.dir.try_clone()?, sub_rel, false)?
        };
        walk(base, Path::new(DIR), create)
    }
}

impl<'a> Document<'a> {
    pub(super) fn open(roots: &'a [Workspace], path: &Path, create: bool) -> Result<Self> {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            return Err(Error::Forbidden);
        };
        if path.to_str().is_none()
            || path
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
            || name.strip_suffix(".md").is_none_or(|s| s.trim().is_empty())
            || name.contains('\\')
            || name.chars().any(char::is_control)
            || !path
                .as_os_str()
                .as_encoded_bytes()
                .ends_with(name.as_bytes())
        {
            return Err(Error::Forbidden);
        }
        let relative = Path::new(DIR).join(name);
        let (root, sub_rel) = if path.is_absolute() {
            let Some(channel_parent) = path.parent() else {
                return Err(Error::Forbidden);
            };
            if channel_parent.file_name().and_then(|n| n.to_str()) != Some("tmux-channel") {
                return Err(Error::Forbidden);
            }
            let Some(docs_parent) = channel_parent.parent() else {
                return Err(Error::Forbidden);
            };
            if docs_parent.file_name().and_then(|n| n.to_str()) != Some("docs") {
                return Err(Error::Forbidden);
            }
            let Some(repo_dir) = docs_parent.parent() else {
                return Err(Error::Forbidden);
            };
            let root = roots
                .iter()
                .filter(|r| repo_dir.starts_with(&r.root))
                .max_by_key(|r| r.root.components().count())
                .ok_or(Error::Forbidden)?;
            let sub_rel = repo_dir
                .strip_prefix(&root.root)
                .map_err(|_| Error::Forbidden)?
                .to_path_buf();
            (root, sub_rel)
        } else {
            let root = roots
                .first()
                .filter(|_| roots.len() == 1 && path == relative)
                .ok_or(Error::Forbidden)?;
            (root, PathBuf::new())
        };
        let dir = root.channel_dir_in(&sub_rel, create)?;
        Ok(Self {
            scope: Scope::Confined { root, sub_rel },
            dir,
            name: name.to_owned(),
        })
    }

    pub(super) fn open_unrestricted(path: &Path, create: bool) -> Result<Document<'static>> {
        if !path.is_absolute()
            || path.to_str().is_none()
            || path
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
        {
            return Err(Error::Forbidden);
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            return Err(Error::Forbidden);
        };
        if name.trim().is_empty()
            || name.contains('\\')
            || name.chars().any(char::is_control)
            || !path
                .as_os_str()
                .as_encoded_bytes()
                .ends_with(name.as_bytes())
        {
            return Err(Error::Forbidden);
        }
        let Some(parent) = path.parent() else {
            return Err(Error::Forbidden);
        };
        if !parent.exists() {
            if create {
                std::fs::create_dir_all(parent)?;
            } else {
                return Err(Error::NotFound);
            }
        }
        let parent_path = parent.canonicalize()?;
        let dir = File::open(&parent_path)?;
        Ok(Document {
            scope: Scope::Unrestricted { parent_path },
            dir,
            name: name.to_owned(),
        })
    }

    pub(super) fn path(&self) -> String {
        match &self.scope {
            Scope::Confined { root, sub_rel } => {
                let base = if sub_rel.as_os_str().is_empty() {
                    root.root.clone()
                } else {
                    root.root.join(sub_rel)
                };
                base.join(DIR)
                    .join(&self.name)
                    .to_string_lossy()
                    .into_owned()
            }
            Scope::Unrestricted { parent_path } => {
                parent_path.join(&self.name).to_string_lossy().into_owned()
            }
        }
    }

    fn revalidate(&self) -> Result<()> {
        let current = match &self.scope {
            Scope::Confined { root, sub_rel } => root.channel_dir_in(sub_rel, false)?,
            Scope::Unrestricted { parent_path } => File::open(parent_path)?,
        };
        if !same_dir(&self.dir, &current)? {
            return Err(CHANGED);
        }
        Ok(())
    }

    pub(super) fn load(&self) -> Result<Option<Disk>> {
        self.revalidate()?;
        read_regular(&self.dir, &self.name)
    }

    /// Atomic NOREPLACE for a new document. EXCHANGE keeps a raced edit
    /// available for verification and rollback when replacing an old one.
    pub(super) fn publish(&self, text: &str, previous: Option<&str>) -> Result<String> {
        self.revalidate()?;
        let tmp = format!(".axon-{}.tmp", Uuid::new_v4());
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut file = File::from(
            fs::openat(&self.dir, tmp.as_str(), flags, Mode::RUSR | Mode::WUSR)
                .map_err(io::Error::from)?,
        );
        let prepared = (|| -> Result<String> {
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
            let stamp = stamp(&file, text)?;
            if self.load()?.as_ref().map(|v| v.stamp.as_str()) != previous
                || read_regular(&self.dir, &tmp)?.is_none_or(|v| v.stamp != stamp)
            {
                return Err(CHANGED);
            }
            let flags = if previous.is_some() {
                RenameFlags::EXCHANGE
            } else {
                RenameFlags::NOREPLACE
            };
            fs::renameat_with(
                &self.dir,
                tmp.as_str(),
                &self.dir,
                self.name.as_str(),
                flags,
            )
            .map_err(io::Error::from)?;
            Ok(stamp)
        })();
        let stamp = match prepared {
            Ok(stamp) => stamp,
            Err(err) => {
                if matches!(same_entry(&self.dir, &tmp, &file), Ok(true)) {
                    let _ = fs::unlinkat(&self.dir, tmp.as_str(), AtFlags::empty());
                }
                return Err(err);
            }
        };
        if let Some(old) = previous {
            // Do not discard the displaced document if the temporary entry
            // itself was exchanged between validation and the rename.
            if !same_entry(&self.dir, &self.name, &file)? {
                return Err(CHANGED);
            }
            if !matches!(read_regular(&self.dir, &tmp), Ok(Some(v)) if v.stamp == old) {
                // Never remove unexpected contents, including on rollback failure.
                if self.load()?.is_some_and(|v| v.stamp == stamp) {
                    fs::renameat_with(
                        &self.dir,
                        tmp.as_str(),
                        &self.dir,
                        self.name.as_str(),
                        RenameFlags::EXCHANGE,
                    )
                    .map_err(io::Error::from)?;
                    if same_entry(&self.dir, &tmp, &file)? {
                        fs::unlinkat(&self.dir, tmp.as_str(), AtFlags::empty())
                            .map_err(io::Error::from)?;
                    }
                }
                return Err(CHANGED);
            }
            fs::unlinkat(&self.dir, tmp.as_str(), AtFlags::empty()).map_err(io::Error::from)?;
        }
        self.dir.sync_all()?;
        if self.load()?.is_none_or(|v| v.stamp != stamp) {
            return Err(CHANGED);
        }
        Ok(stamp)
    }

    pub(super) fn sync(&self) -> Result<()> {
        self.dir.sync_all()?;
        self.revalidate()
    }
}

fn same_entry(dir: &File, name: &str, file: &File) -> io::Result<bool> {
    let stat = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
    let opened = fs::fstat(file)?;
    Ok(opened.st_ino == stat.st_ino && opened.st_dev == stat.st_dev)
}

fn stamp(file: &File, text: &str) -> Result<String> {
    let m = file.metadata()?;
    if !m.is_file() || m.nlink() != 1 || m.len() != text.len() as u64 {
        return Err(CHANGED);
    }
    Ok(format!("{}:{}:{}", m.dev(), m.ino(), sha256_hex(text)))
}

fn read_regular(dir: &File, name: &str) -> Result<Option<Disk>> {
    let stat = match fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => return Err(io::Error::from(e).into()),
    };
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_nlink != 1 {
        return Err(Error::Forbidden);
    }
    let flags =
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let file = File::from(fs::openat(dir, name, flags, Mode::empty()).map_err(io::Error::from)?);
    let m = file.metadata()?;
    let opened = fs::fstat(&file).map_err(io::Error::from)?;
    if !m.is_file()
        || m.nlink() != 1
        || opened.st_ino != stat.st_ino
        || opened.st_dev != stat.st_dev
    {
        return Err(CHANGED);
    }
    // Enforce the bound on the opened descriptor, then check again in
    // case the file grew during the bounded read.
    check_size(usize::try_from(m.len()).unwrap_or(usize::MAX))?;
    let mut text = String::new();
    (&file).take(m.len() + 1).read_to_string(&mut text)?;
    check_size(text.len())?;
    if !same_entry(dir, name, &file)? {
        return Err(CHANGED);
    }
    Ok(Some(Disk {
        stamp: stamp(&file, &text)?,
        text,
    }))
}
