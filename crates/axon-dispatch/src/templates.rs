//! The templates of this host. See `axon_proto::template`.
use axon_proto::template::{Template, TemplateInput, TemplatePlace, template_params};
use chrono::Utc;
use rusqlite::{OptionalExtension, Row, Transaction, params};
use uuid::Uuid;

use crate::{Error, Result, Store};

pub(crate) const SCHEMA: &str = "
CREATE TABLE templates (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL UNIQUE,
    command TEXT NOT NULL,
    prompt TEXT NOT NULL,
    session_id TEXT, session_name TEXT, cwd TEXT,
    updated_at INTEGER NOT NULL,
    CHECK ((session_id IS NULL) = (cwd IS NULL)),
    CHECK ((session_id IS NULL) = (session_name IS NULL))
) STRICT;
";

const NAME_MAX: usize = 40;
const COMMAND_MAX: usize = 4 << 10;
const PROMPT_MAX: usize = 32 << 10;

#[derive(Clone)]
pub struct TemplateService(Store);

impl TemplateService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// In the order of creation, which is also that of the number keys.
    pub fn list(&self) -> Result<Vec<Template>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(&format!("{SELECT} ORDER BY rowid"))?;
            let rows = stmt.query_map([], decode)?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn get(&self, id: &str) -> Result<Template> {
        self.0.read(|tx| get(tx, id))
    }

    pub fn create(&self, input: TemplateInput) -> Result<Template> {
        let input = checked(input)?;
        let id = Uuid::new_v4().to_string();
        self.0.write(|tx| {
            refuse_duplicate(tx, &input.name, &id)?;
            let place = input.place.as_ref();
            tx.execute(
                "INSERT INTO templates(id,name,command,prompt,session_id,session_name,cwd,updated_at)
                 VALUES(?,?,?,?,?,?,?,?)",
                params![
                    id,
                    input.name,
                    input.command,
                    input.prompt,
                    place.map(|p| &p.session_id),
                    place.map(|p| &p.session_name),
                    place.map(|p| &p.cwd),
                    Utc::now().timestamp()
                ],
            )?;
            get(tx, &id)
        })
    }

    pub fn replace(&self, id: &str, input: TemplateInput) -> Result<Template> {
        let input = checked(input)?;
        self.0.write(|tx| {
            get(tx, id)?;
            refuse_duplicate(tx, &input.name, id)?;
            let place = input.place.as_ref();
            tx.execute(
                "UPDATE templates SET name=?,command=?,prompt=?,session_id=?,session_name=?,cwd=?,updated_at=?
                 WHERE id=?",
                params![
                    input.name,
                    input.command,
                    input.prompt,
                    place.map(|p| &p.session_id),
                    place.map(|p| &p.session_name),
                    place.map(|p| &p.cwd),
                    Utc::now().timestamp(),
                    id
                ],
            )?;
            get(tx, id)
        })
    }

    pub fn delete(&self, id: &str) -> Result<()> {
        self.0.write(|tx| {
            if tx.execute("DELETE FROM templates WHERE id=?", [id])? == 0 {
                return Err(Error::NotFound);
            }
            Ok(())
        })
    }
}

const SELECT: &str = "SELECT id,name,command,prompt,session_id,session_name,cwd FROM templates";

fn get(tx: &Transaction<'_>, id: &str) -> Result<Template> {
    tx.query_row(&format!("{SELECT} WHERE id=?"), [id], decode)
        .optional()?
        .ok_or(Error::NotFound)
}

fn decode(row: &Row<'_>) -> rusqlite::Result<Template> {
    let prompt: String = row.get(3)?;
    let place = match (row.get(4)?, row.get(5)?, row.get(6)?) {
        (Some(session_id), Some(session_name), Some(cwd)) => Some(TemplatePlace {
            session_id,
            session_name,
            cwd,
        }),
        _ => None,
    };
    Ok(Template {
        id: row.get(0)?,
        name: row.get(1)?,
        command: row.get(2)?,
        params: template_params(&prompt),
        prompt,
        place,
    })
}

/// `axon start` finds a template by its name.
fn refuse_duplicate(tx: &Transaction<'_>, name: &str, id: &str) -> Result<()> {
    let taken: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM templates WHERE name=? AND id<>?)",
        [name, id],
        |r| r.get(0),
    )?;
    if taken {
        return Err(Error::Conflict("a template with this name exists already"));
    }
    Ok(())
}

pub(crate) fn sync_session_name_in_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    name: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE templates SET session_name=? WHERE session_id=?",
        [name, session_id],
    )?;
    Ok(())
}

/// The host that has the directory expands `~`.
pub fn check_directory(cwd: &str) -> Result<()> {
    if !(cwd.starts_with('/') || cwd == "~" || cwd.starts_with("~/"))
        || cwd.chars().any(char::is_control)
    {
        return Err(Error::Invalid("the directory must be an absolute path"));
    }
    Ok(())
}

/// Whether an argument can follow. After `;` it would be run as a command, and
/// in a comment it would be lost. With quotes, only the shell can tell what is
/// a comment, so such a command is taken as it is.
fn takes_argument(command: &str) -> bool {
    let body = command.trim_end_matches('\\');
    let is_escaped = |text: &str| (text.len() - text.trim_end_matches('\\').len()) % 2 == 1;
    if is_escaped(command) {
        return false;
    }
    if let Some(rest) = body.strip_suffix([';', '&', '|', '<', '>'])
        && body.len() == command.len()
        && !is_escaped(rest)
    {
        return false;
    }
    let mut last = ' ';
    command.contains(['\'', '"', '`', '\\'])
        || command.chars().all(|c| {
            let before = std::mem::replace(&mut last, c);
            c != '#' || !(before.is_whitespace() || ";&|()".contains(before))
        })
}

fn checked(mut input: TemplateInput) -> Result<TemplateInput> {
    for text in [&mut input.name, &mut input.command, &mut input.prompt] {
        *text = text.trim().to_owned();
    }
    if input.name.is_empty()
        || input.name.chars().count() > NAME_MAX
        || input.name.chars().any(char::is_control)
    {
        return Err(Error::Invalid("the name must have 1 to 40 characters"));
    }
    if input.command.is_empty() || input.command.chars().any(char::is_control) {
        return Err(Error::Invalid("the command must be a single line"));
    }
    if input.command.len() > COMMAND_MAX {
        return Err(Error::Invalid("the command is too long"));
    }
    if !takes_argument(&input.command) {
        return Err(Error::Invalid(
            "the command must not end in an operator or a comment, as the prompt follows it",
        ));
    }
    if input.prompt.len() > PROMPT_MAX {
        return Err(Error::Invalid("the prompt is too long"));
    }
    if input.prompt.contains('\0') {
        return Err(Error::Invalid("the prompt has an invalid character"));
    }
    if input.prompt.starts_with('-') {
        return Err(Error::Invalid("the prompt cannot start with \"-\""));
    }
    if let Some(place) = &mut input.place {
        place.session_name = place.session_name.trim().to_owned();
        axon_proto::address::validate_id(&place.session_id)?;
        crate::tree::check_name(&place.session_name)?;
        check_directory(&place.cwd)?;
    }
    Ok(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(name: &str) -> TemplateInput {
        TemplateInput {
            name: name.into(),
            command: "clt".into(),
            prompt: "/review-pr {pr}".into(),
            place: None,
        }
    }

    #[test]
    fn templates_keep_their_order_and_survive_a_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("state.db");
        let service = TemplateService::new(Store::open(&file, "node")?);
        let first = service.create(input(" zeta "))?;
        assert_eq!(first.name, "zeta");
        assert_eq!(first.params, ["pr"]);
        let second = service.create(input("alpha"))?;
        let place = TemplatePlace {
            session_id: "s-1".into(),
            session_name: "review".into(),
            cwd: "/work".into(),
        };
        let edited = service.replace(
            &first.id,
            TemplateInput {
                prompt: String::new(),
                place: Some(place.clone()),
                ..input("zeta")
            },
        )?;
        assert_eq!(edited.place, Some(place));
        assert!(edited.params.is_empty());
        drop(service);

        let service = TemplateService::new(Store::open(&file, "node")?);
        assert_eq!(service.list()?, [edited, second.clone()]);
        service.delete(&first.id)?;
        assert!(matches!(service.delete(&first.id), Err(Error::NotFound)));
        assert!(matches!(service.get(&first.id), Err(Error::NotFound)));
        assert!(matches!(
            service.replace(&first.id, input("zeta")),
            Err(Error::NotFound)
        ));
        assert_eq!(service.list()?, [second]);
        Ok(())
    }

    #[test]
    fn names_are_unique_and_input_is_checked() -> Result<()> {
        let service = TemplateService::new(Store::open(":memory:", "node")?);
        let one = service.create(input("one"))?;
        let two = service.create(input("two"))?;
        assert!(matches!(
            service.create(input("one")),
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            service.replace(&two.id, input("one")),
            Err(Error::Conflict(_))
        ));
        service.replace(&one.id, input("one"))?;
        let place = |cwd: &str| {
            Some(TemplatePlace {
                session_id: "s".into(),
                session_name: "s".into(),
                cwd: cwd.into(),
            })
        };
        for bad in [
            input(" "),
            input(&"x".repeat(41)),
            TemplateInput {
                command: "a\nb".into(),
                ..input("x")
            },
            TemplateInput {
                command: " ".into(),
                ..input("x")
            },
            TemplateInput {
                prompt: "x".repeat(PROMPT_MAX + 1),
                ..input("x")
            },
            TemplateInput {
                place: place("work"),
                ..input("x")
            },
            TemplateInput {
                prompt: "- {pr}".into(),
                ..input("x")
            },
            TemplateInput {
                command: "clt;".into(),
                ..input("x")
            },
        ] {
            assert!(service.create(bad.clone()).is_err(), "{bad:?}");
        }
        assert_eq!(service.list()?.len(), 2);
        Ok(())
    }

    #[test]
    fn the_prompt_can_follow_the_command() {
        for good in [
            "clt",
            "A=1 clt --model x",
            "cd x && clt",
            "bash -c 'a; b # c &'",
            r#"x "$(printf "%s # ok" hi)""#,
            r"x $'Don\'t'",
            r"x \;",
            "x a#b $#",
        ] {
            assert!(takes_argument(good), "{good}");
        }
        for bad in [
            "clt;",
            "clt &",
            "clt |",
            "clt >",
            "clt # team",
            "clt&&#team",
            r"x \",
            r"x \\;",
        ] {
            assert!(!takes_argument(bad), "{bad}");
        }
    }

    #[test]
    fn a_renamed_session_keeps_its_templates() -> Result<()> {
        let store = Store::open(":memory:", "node")?;
        let service = TemplateService::new(store.clone());
        let tree = crate::WorkspaceTreeService::new(store);
        tree.create_session("s-1", "old")?;
        let place = |id: &str| TemplatePlace {
            session_id: id.into(),
            session_name: "old".into(),
            cwd: "/".into(),
        };
        for (name, id) in [("a", "s-1"), ("b", "s-2")] {
            service.create(TemplateInput {
                place: Some(place(id)),
                ..input(name)
            })?;
        }
        tree.rename_session("s-1", "new")?;
        let names: Vec<_> = service
            .list()?
            .into_iter()
            .map(|t| t.place.unwrap().session_name)
            .collect();
        assert_eq!(names, ["new", "old"]);
        Ok(())
    }
}
