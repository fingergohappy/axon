use std::{fs, io::Read, os::unix::fs::symlink, path::PathBuf};

use axon_proto::v2::ChannelAppendKind;
use tempfile::{TempDir, tempdir};

use super::*;

const DOC: &str = "docs/axon-channel/exchange.md";
const TASK: &str = "# Test\n\n## Task — sender → target\n\nbrief";

fn report() -> ChannelAppendRequest {
    ChannelAppendRequest {
        dispatch_id: None,
        round: None,
        section_id: "s1".into(),
        kind: ChannelAppendKind::Report,
        heading: "## Report".into(),
        body: "details".into(),
        status_line: Some("DONE: ok".into()),
    }
}

fn fixture() -> (TempDir, PathBuf, ChannelService) {
    let temp = tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let store = Store::open(":memory:", "origin").unwrap();
    let svc = ChannelService::new(store, &[root.display().to_string()]).unwrap();
    (temp, root, svc)
}

#[test]
fn fail_closed_and_confined_to_authorized_documents() {
    let (_temp, root, svc) = fixture();
    let denied = ChannelService::new(svc.store.clone(), &[]).unwrap();
    let path = root.join(DOC);
    assert!(matches!(denied.create(&path, TASK), Err(Error::Forbidden)));
    for invalid in [
        "../docs/axon-channel/escape.md",
        "docs/axon-channel/../axon-channel/escape.md",
        "docs/axon-channel/a/b.md",
        "docs/axon-channel/.md",
        "docs/axon-channel/a.txt",
        "docs/axon-channel/a.md/",
        "docs/axon-channel/a.md/.",
        "docs/axon-channel/a.md\0",
    ] {
        assert!(svc.create(invalid, TASK).is_err(), "{invalid:?}");
    }
    assert!(svc.create(root.join("other").join(DOC), TASK).is_err());
    assert!(!root.join("docs").exists());
    let id = svc.create(&path, TASK).unwrap().channel_id;
    assert!(denied.read(&id).is_err());
    assert!(denied.append(&id, &report()).is_err());
    assert!(svc.read(&ChannelId::new("peer", id.id()).unwrap()).is_err());
    assert_eq!(fs::read_to_string(path).unwrap(), TASK);
}

#[test]
fn intermediate_and_leaf_links_special_files_and_workspace_replacement() {
    let (_temp, root, svc) = fixture();
    let external = root.join("other");
    fs::create_dir(&external).unwrap();
    let docs = root.join("docs");
    let alias = root.join("alias");
    symlink(&root, &alias).unwrap();
    assert!(ChannelService::new(svc.store.clone(), &[alias.display().to_string()]).is_err());
    symlink(&external, &docs).unwrap();
    assert!(svc.create(DOC, TASK).is_err());
    fs::remove_file(&docs).unwrap();
    fs::create_dir(&docs).unwrap();
    let dir = docs.join("axon-channel");
    symlink(&external, &dir).unwrap();
    assert!(svc.create(DOC, TASK).is_err());
    fs::remove_file(&dir).unwrap();
    fs::create_dir(&dir).unwrap();
    let path = root.join(DOC);
    let victim = external.join("victim.md");
    fs::write(&victim, TASK).unwrap();
    symlink(&victim, &path).unwrap();
    assert!(svc.register(DOC).is_err());
    fs::remove_file(&path).unwrap();
    fs::hard_link(&victim, &path).unwrap();
    assert!(svc.register(DOC).is_err());
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(svc.register(DOC).is_err());
    fs::remove_dir(&path).unwrap();
    let id = svc.create(DOC, TASK).unwrap().channel_id;
    fs::remove_file(&path).unwrap();
    symlink(&victim, &path).unwrap();
    assert!(svc.append(&id, &report()).is_err());
    assert_eq!(fs::read_to_string(victim).unwrap(), TASK);
    let pinned = ChannelService::new(svc.store.clone(), &[external.display().to_string()]).unwrap();
    fs::rename(&external, root.join("moved")).unwrap();
    fs::create_dir(&external).unwrap();
    assert!(pinned.create(DOC, TASK).is_err());
}

#[test]
fn report_headings_status_and_fences() {
    for status in ["DONE: ok", "QUESTION: what?", "BLOCKED: help"] {
        let mut req = report();
        req.status_line = Some(status.into());
        req.heading = "## 回报 — target".into();
        assert_eq!(validate_report(&req).unwrap(), status);
    }
    for status in [
        None,
        Some("ready"),
        Some("DONE:"),
        Some("done: ok"),
        Some("other DONE: ok"),
    ] {
        let mut req = report();
        req.status_line = status.map(str::to_string);
        assert!(validate_report(&req).is_err());
    }
    for heading in [
        "Report",
        "## Reporter",
        "## 回报表",
        "## Follow-up",
        "## Report — x\n## Task",
    ] {
        let mut req = report();
        req.heading = heading.into();
        assert!(validate_report(&req).is_err());
    }
    let mut req = report();
    req.status_line = Some(format!("DONE: a\r\nb\t\x1b[201~ {}", "测".repeat(200)));
    let line = validate_report(&req).unwrap();
    assert_eq!(line.chars().count(), 160);
    assert!(line.starts_with("DONE: a b [201~ "));
    for body in [
        "## Follow-up",
        "evidence\r  ## Task",
        "~~~rust\n## Follow-up",
        "\n##\tReport",
    ] {
        req.body = body.into();
        assert!(validate_report(&req).is_err());
    }
    req.body = "````md\n```\n## Report\n````\n~~~\n## Task\n~~~".into();
    assert!(validate_report(&req).is_ok());
    assert!(markdown::validate_initial("```md\n## Task\n```").is_err());
    assert!(markdown::validate_initial("## Task\n## Report\nno status").is_err());
    req.kind = ChannelAppendKind::FollowUp;
    assert!(markdown::section(&req).is_err());
    req.heading = "## Follow-up".into();
    assert!(markdown::section(&req).is_err());
    req.status_line = None;
    assert!(markdown::section(&req).is_ok());
    req.dispatch_id = Some("../bad".into());
    assert!(markdown::section(&req).is_err());
}

#[test]
fn atomic_import_append_retry_and_external_edit_conflicts() {
    let (_temp, root, svc) = fixture();
    let path = root.join(DOC);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, TASK).unwrap();
    let mut before = fs::File::open(&path).unwrap();
    let id = svc.register(&path).unwrap().channel_id;
    assert_eq!(svc.create(DOC, TASK).unwrap().channel_id, id);
    let mut req = report();
    svc.append(&id, &req).unwrap();
    svc.append(&id, &req).unwrap();
    let mut original = String::new();
    before.read_to_string(&mut original).unwrap();
    assert_eq!(original, TASK);
    let expected = format!("{TASK}\n\n## Report\n\nDONE: ok\ndetails\n");
    assert_eq!(fs::read_to_string(&path).unwrap(), expected);
    assert_eq!(svc.read(&id).unwrap(), expected);
    assert_eq!(svc.store.cursor().unwrap().seq, 2);
    req.round = Some(1);
    assert!(matches!(svc.append(&id, &req), Err(Error::Conflict(_))));
    req.round = None;
    req.body.push('!');
    assert!(matches!(svc.append(&id, &req), Err(Error::Conflict(_))));
    fs::write(&path, "external").unwrap();
    req.section_id = "s2".into();
    assert!(matches!(svc.append(&id, &req), Err(Error::Conflict(_))));
    assert!(svc.register(DOC).is_err());
    assert!(svc.read(&id).is_err());
    assert_eq!(fs::read_to_string(path).unwrap(), "external");
    assert_eq!(svc.store.cursor().unwrap().seq, 2);
}

#[test]
fn pending_projection_recovers_before_and_after_rename() {
    let temp = tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let open = || {
        ChannelService::new(
            Store::open(root.join("test.db"), "origin").unwrap(),
            &[root.display().to_string()],
        )
        .unwrap()
    };
    let svc = open();
    let id = svc.create(DOC, TASK).unwrap().channel_id;
    let mut req = report();
    svc.record(&id, &req).unwrap();
    drop(svc);
    assert_eq!(fs::read_to_string(root.join(DOC)).unwrap(), TASK);
    let svc = open();
    assert_eq!(svc.recover_pending().unwrap().recovered, 1);
    req.section_id = "s2".into();
    svc.record(&id, &req).unwrap();
    let interrupted: Result<()> = svc.store.write(|tx| {
        svc.project(tx, &id)?;
        Err(Error::Invalid("simulate crash before SQLite commit"))
    });
    assert!(matches!(interrupted, Err(Error::Invalid(_))));
    drop(svc);
    let svc = open();
    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 1);
    assert!(rep.failed.is_empty());
    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 0);
    assert!(rep.failed.is_empty());
    svc.append(&id, &req).unwrap();
    assert_eq!(svc.read(&id).unwrap().matches("## Report").count(), 2);
    req.section_id = "s3".into();
    svc.record(&id, &req).unwrap();
    fs::write(root.join(DOC), "external").unwrap();
    let other = "docs/axon-channel/second.md";
    let other_id = svc.create(other, TASK).unwrap().channel_id;
    svc.record(&other_id, &req).unwrap();
    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 1);
    assert_eq!(rep.failed.len(), 1);
    assert_eq!(rep.failed[0].0, id);
    assert_eq!(fs::read_to_string(root.join(DOC)).unwrap(), "external");
    assert!(
        fs::read_to_string(root.join(other))
            .unwrap()
            .contains("DONE: ok")
    );
}

#[test]
fn concurrent_appends_materialize_latest_log_once() {
    let (_temp, root, svc) = fixture();
    let id = svc.create(DOC, TASK).unwrap().channel_id;
    std::thread::scope(|scope| {
        for i in 0..8 {
            let (id, svc) = (id.clone(), svc.clone());
            scope.spawn(move || {
                let mut req = report();
                req.section_id = format!("s{}", i % 4);
                req.body = format!("result {}", i % 4);
                svc.append(&id, &req).unwrap();
            });
        }
    });
    let text = svc.read(&id).unwrap();
    for i in 0..4 {
        assert_eq!(text.matches(&format!("result {i}")).count(), 1);
    }
    assert_eq!(fs::read_to_string(root.join(DOC)).unwrap(), text);
    assert_eq!(svc.store.cursor().unwrap().seq, 5);
}

#[test]
fn oversized_create_and_import_never_enter_the_log() {
    let (_temp, root, svc) = fixture();
    let path = root.join(DOC);
    let mut task = TASK.to_owned();
    task.push_str(&"x".repeat(MAX_DOCUMENT_BYTES + 1 - TASK.len()));
    assert!(matches!(
        svc.create(DOC, &task),
        Err(Error::Invalid("channel document exceeds 8 MiB"))
    ));
    assert!(!path.exists());

    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, TASK).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(MAX_DOCUMENT_BYTES as u64 + 1)
        .unwrap();
    assert!(matches!(
        svc.register(DOC),
        Err(Error::Invalid("channel document exceeds 8 MiB"))
    ));
    assert_eq!(svc.store.cursor().unwrap().seq, 0);
    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 0);
    assert!(rep.failed.is_empty());
}

#[test]
fn append_checks_final_byte_size_before_commit_and_retries_at_limit() {
    let (_temp, root, svc) = fixture();
    let id = svc.create(DOC, TASK).unwrap().channel_id;
    let mut req = report();
    let overhead = format!("{TASK}\n\n## Report\n\nDONE: ok\n\n").len();
    req.body = "x".repeat(MAX_DOCUMENT_BYTES - overhead - "测".len());
    req.body.push_str("测!");
    assert!(matches!(
        svc.append(&id, &req),
        Err(Error::Invalid("channel document exceeds 8 MiB"))
    ));
    assert_eq!(svc.store.cursor().unwrap().seq, 1);
    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 0);
    assert!(rep.failed.is_empty());
    assert_eq!(svc.read(&id).unwrap(), TASK);

    // The failed request must not reserve its section ID.
    req.body.pop();
    svc.append(&id, &req).unwrap();
    svc.append(&id, &req).unwrap();
    assert_eq!(svc.store.cursor().unwrap().seq, 2);
    assert_eq!(
        fs::metadata(root.join(DOC)).unwrap().len(),
        MAX_DOCUMENT_BYTES as u64
    );
}

#[test]
fn registration_recovers_same_file_by_stamp_without_case_folding() {
    let (_temp, root, svc) = fixture();
    let id = svc.create(DOC, TASK).unwrap().channel_id;
    svc.append(&id, &report()).unwrap();
    let alias = root.join("docs/axon-channel/Exchange.md");
    if alias.exists() {
        // Actual case-insensitive filesystem.
        assert_eq!(svc.register(&alias).unwrap().channel_id, id);
    } else {
        // On a case-sensitive filesystem exercise the same lookup miss using
        // a redundant separator in the stored absolute path.
        let spelling = format!("{}//{DOC}", root.display());
        svc.store
            .write(|tx| {
                tx.execute("UPDATE channels SET doc_path=?", [&spelling])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(svc.register(DOC).unwrap().channel_id, id);
        assert_ne!(svc.create(&alias, TASK).unwrap().channel_id, id);
    }
    assert_eq!(svc.create(DOC, TASK).unwrap().channel_id, id);
    assert!(matches!(
        svc.create(DOC, "## Task\nnew"),
        Err(Error::Conflict(_))
    ));
}

#[test]
fn confined_allows_existing_nested_worktrees_and_unrestricted_allows_any_path() {
    let (_temp, root, svc) = fixture();
    let worktree = root.join("nested/worktree");
    fs::create_dir_all(&worktree).unwrap();
    let nested_doc = worktree.join(DOC);
    let nested_id = svc.create(&nested_doc, TASK).unwrap().channel_id;
    svc.append(&nested_id, &report()).unwrap();
    assert!(svc.read(&nested_id).unwrap().contains("DONE: ok"));

    // Symlinked intermediate directory is still rejected under confined roots.
    let link = root.join("link-wt");
    symlink(&worktree, &link).unwrap();
    assert!(svc.create(link.join(DOC), TASK).is_err());

    // Unrestricted mode allows arbitrary directories and filenames.
    let any_dir = tempdir().unwrap();
    let any_doc = any_dir.path().join("deep/custom/brief.md");
    let open =
        ChannelService::new_unrestricted(Store::open(":memory:", "origin").unwrap()).unwrap();
    let id = open.create(&any_doc, TASK).unwrap().channel_id;
    open.append(&id, &report()).unwrap();
    assert!(open.read(&id).unwrap().contains("DONE: ok"));
    assert_eq!(open.register(&any_doc).unwrap().channel_id, id);
    // Traversal and leaf symlinks are still rejected.
    assert!(
        open.create(any_dir.path().join("../escape.md"), TASK)
            .is_err()
    );
    let sym = any_dir.path().join("sym.md");
    symlink(&any_doc, &sym).unwrap();
    assert!(open.register(&sym).is_err());
}

#[test]
fn unrestricted_deduplicates_symlinked_worktree_channel_dir() {
    let tmp = tempdir().unwrap();
    let main_chan = tmp.path().join("main/docs/axon-channel");
    let wt_docs = tmp.path().join("wt/docs");
    fs::create_dir_all(&main_chan).unwrap();
    fs::create_dir_all(&wt_docs).unwrap();
    let wt_chan = wt_docs.join("axon-channel");
    symlink(&main_chan, &wt_chan).unwrap();

    let svc = ChannelService::new_unrestricted(Store::open(":memory:", "origin").unwrap()).unwrap();

    // Case 1: created via real path, then registered/created via symlinked worktree path.
    let real_a = main_chan.join("real-first.md");
    let link_a = wt_chan.join("real-first.md");
    let id_a = svc.create(&real_a, TASK).unwrap().channel_id;
    assert_eq!(svc.register(&link_a).unwrap().channel_id, id_a);
    assert_eq!(svc.create(&link_a, TASK).unwrap().channel_id, id_a);

    // Case 2: created via symlinked worktree path, then registered/created via real path.
    let link_b = wt_chan.join("link-first.md");
    let real_b = main_chan.join("link-first.md");
    let id_b = svc.create(&link_b, TASK).unwrap().channel_id;
    assert_eq!(svc.register(&real_b).unwrap().channel_id, id_b);
    assert_eq!(svc.create(&real_b, TASK).unwrap().channel_id, id_b);
    svc.append(&id_b, &report()).unwrap();
    assert!(svc.read(&id_b).unwrap().contains("DONE: ok"));
}

#[test]
fn create_failure_rolls_back_channel_row_without_leaving_pending() {
    use std::os::unix::fs::PermissionsExt;

    let (_temp, root, svc) = fixture();
    let dir = root.join("docs/axon-channel");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();

    let res = svc.create(DOC, TASK);
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();

    assert!(res.is_err(), "expected create to fail on read-only dir");
    let (channels, sections): (i64, i64) = svc
        .store
        .read(|tx| {
            Ok((
                tx.query_row("SELECT count(*) FROM channels", [], |r| r.get(0))?,
                tx.query_row("SELECT count(*) FROM channel_sections", [], |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(channels, 0, "failed create must not leave channels row");
    assert_eq!(sections, 0, "failed create must not leave section row");
    assert_eq!(svc.store.cursor().unwrap().seq, 0);
    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 0);
    assert!(rep.failed.is_empty());
}

#[test]
fn recover_pending_isolates_missing_dir_and_external_edit_failures() {
    let tmp = tempdir().unwrap();
    let svc = ChannelService::new_unrestricted(Store::open(":memory:", "origin").unwrap()).unwrap();
    let missing = tmp.path().join("gone/a.md");
    let edited = tmp.path().join("keep/b.md");
    let healthy = tmp.path().join("keep/c.md");
    let id_missing = svc.create(&missing, TASK).unwrap().channel_id;
    let id_edited = svc.create(&edited, TASK).unwrap().channel_id;
    let id_healthy = svc.create(&healthy, TASK).unwrap().channel_id;

    let req = report();
    svc.record(&id_missing, &req).unwrap();
    svc.record(&id_edited, &req).unwrap();
    svc.record(&id_healthy, &req).unwrap();

    fs::remove_dir_all(missing.parent().unwrap()).unwrap();
    fs::write(&edited, "edited outside axon").unwrap();

    let rep = svc.recover_pending().unwrap();
    assert_eq!(rep.recovered, 1);
    assert_eq!(rep.failed.len(), 2);
    let failed_ids: std::collections::HashSet<_> = rep.failed.iter().map(|(id, _)| id).collect();
    assert!(failed_ids.contains(&id_missing));
    assert!(failed_ids.contains(&id_edited));
    assert!(fs::read_to_string(&healthy).unwrap().contains("DONE: ok"));
}

#[test]
fn accept_external_edit_adopts_disk_content_for_idle_and_pending_channels() {
    let (_temp, root, svc) = fixture();
    let doc = root.join(DOC);
    let id = svc.create(DOC, TASK).unwrap().channel_id;
    let first = report();
    svc.append(&id, &first).unwrap();

    // Case 1: external edit while pending=0 -> append fails with Conflict;
    // accept_external_edit adopts disk content and preserves first.section_id dedup.
    let edited = format!("{TASK}\n\n## Manual Note\n\nuser edit\n");
    fs::write(&doc, &edited).unwrap();
    let mut second = report();
    second.section_id = "sec-2".into();
    second.body = "after manual edit".into();
    assert!(matches!(
        svc.append(&id, &second),
        Err(Error::Conflict("external document edit"))
    ));

    let meta = svc.accept_external_edit_by_path(&doc).unwrap();
    assert_eq!(meta.channel_id, id);
    // Replaying `first` is still idempotent (no duplicate appended).
    svc.append(&id, &first).unwrap();
    assert_eq!(svc.read(&id).unwrap(), edited);
    // Retrying `second` now succeeds on top of the accepted manual edit!
    svc.append(&id, &second).unwrap();
    let after_second = svc.read(&id).unwrap();
    assert!(after_second.contains("## Manual Note"));
    assert!(after_second.contains("after manual edit"));

    // Case 2: external edit while pending=1 -> accept_external_edit adopts disk
    // content AND materializes the pending trailing section on top.
    let mut third = report();
    third.section_id = "sec-3".into();
    third.body = "pending section".into();
    svc.record(&id, &third).unwrap();
    fs::write(&doc, format!("{after_second}\n## Concurrent User Note\n")).unwrap();
    assert!(matches!(
        svc.read(&id),
        Err(Error::Conflict("external edit during channel projection"))
    ));
    svc.accept_external_edit(&id).unwrap();
    let final_doc = svc.read(&id).unwrap();
    assert!(final_doc.contains("## Concurrent User Note"));
    assert!(final_doc.contains("pending section"));
    assert_eq!(fs::read_to_string(&doc).unwrap(), final_doc);
}
