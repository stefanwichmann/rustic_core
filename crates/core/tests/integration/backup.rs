use std::{
    path::{Path, PathBuf},
    str::FromStr,
};

use anyhow::Result;
use insta::Settings;
use pretty_assertions::assert_eq;
use rstest::rstest;

use rustic_core::{
    BackupOptions, CommandInput, Grouped, LocalSourceSaveOptions, ParentOptions, PathList,
    SnapshotGroupCriterion, SnapshotOptions, StringList, TimeOption,
    repofile::{PackId, SnapshotFile},
};

use super::{
    RepoOpen, TestSource, assert_with_win, insta_node_redaction, insta_snapshotfile_redaction,
    set_up_repo, tar_gz_testdata,
};

#[rstest]
fn test_backup_with_tar_gz_passes(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
    insta_snapshotfile_redaction: Settings,
    insta_node_redaction: Settings,
) -> Result<()> {
    // uncomment for logging output
    // SimpleLogger::init(log::LevelFilter::Debug, Config::default())?;

    // Fixtures
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);

    let paths = &source.path_list();

    // we use as_path to not depend on the actual tempdir
    let opts = BackupOptions::default().as_path(PathBuf::from_str("test")?);

    // first backup
    let first_snapshot = repo.backup(&opts, paths, SnapshotFile::default())?;

    // We can also bind to scope ( https://docs.rs/insta/latest/insta/struct.Settings.html#method.bind_to_scope )
    // But I think that can get messy with a lot of tests, also checking which settings are currently applied
    // will be probably harder
    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("backup-tar-summary-first", &first_snapshot);
    });

    assert_eq!(first_snapshot.get_parents(), []);

    // tree of first backup
    // re-read index
    let repo = repo.to_indexed_ids()?;
    let tree = repo.node_from_path(first_snapshot.tree, Path::new("test/0/tests"))?;
    let tree: rustic_core::repofile::Tree = repo.get_tree(&tree.subtree.expect("Sub tree"))?;

    insta_node_redaction.bind(|| {
        assert_with_win("backup-tar-tree", tree);
    });

    // get all snapshots and check them
    let all_snapshots = repo.get_all_snapshots()?;
    assert_eq!(vec![first_snapshot.clone()], all_snapshots);
    // save list of pack files
    let packs1: Vec<PackId> = repo.list()?.collect();

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // second backup
    let second_snapshot = repo.backup(&opts, paths, SnapshotFile::default())?;

    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("backup-tar-summary-second", &second_snapshot);
    });

    assert_eq!(second_snapshot.get_parents(), &[first_snapshot.id]);
    assert_eq!(first_snapshot.tree, second_snapshot.tree);

    // pack files should be unchanged
    let packs2: Vec<_> = repo.list()?.collect();
    assert_eq!(packs1, packs2);

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // third backup with tags and explicitly given parent
    let snap = SnapshotOptions::default()
        .tags([StringList::from_str("a,b")?])
        .to_snapshot()?;
    let opts =
        opts.parent_opts(ParentOptions::default().parents(vec![second_snapshot.id.to_string()]));
    let third_snapshot = repo.backup(&opts, paths, snap)?;

    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("backup-tar-summary-third", &third_snapshot);
    });
    assert_eq!(third_snapshot.get_parents(), &[second_snapshot.id]);
    assert_eq!(third_snapshot.tree, second_snapshot.tree);

    // get all snapshots and check them
    let mut all_snapshots = repo.get_all_snapshots()?;
    all_snapshots.sort_unstable();
    assert_eq!(
        vec![first_snapshot.clone(), second_snapshot, third_snapshot],
        all_snapshots
    );

    // pack files should be unchanged
    let packs2: Vec<_> = repo.list()?.collect();
    assert_eq!(packs1, packs2);
    let packs3: Vec<_> = repo.list()?.collect();
    assert_eq!(packs1, packs3);

    // Check if snapshots can be retrieved
    let mut ids: Vec<_> = all_snapshots.iter().map(|sn| sn.id.to_string()).collect();
    let snaps = repo.get_snapshots(&ids)?;
    assert_eq!(snaps, all_snapshots);

    // reverse order and add duplicate snapshot - test if update_snapshots works as expected
    all_snapshots.reverse();
    all_snapshots.push(first_snapshot.clone());
    ids.reverse();
    ids.push(first_snapshot.id.to_string());
    let snaps = repo.update_snapshots(snaps, &ids)?;
    assert_eq!(snaps, all_snapshots);

    // get snapshot group
    let group_by = SnapshotGroupCriterion::new().tags(true);
    let mut snapshots = repo.get_all_snapshots()?;

    // sort to get unique result
    snapshots.sort();

    insta_snapshotfile_redaction.bind(|| {
        assert_with_win(
            "backup-tar-groups",
            Grouped::from_items(snapshots, group_by).groups,
        );
    });

    // filter snapshots by tag
    let filter = |snap: &SnapshotFile| snap.tags.contains("a");
    let snaps = repo.get_matching_snapshots(filter)?;
    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("backup-tar-matching-snaps", &snaps);
    });

    Ok(())
}

#[rstest]
fn test_backup_dry_run_with_tar_gz_passes(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
    insta_snapshotfile_redaction: Settings,
    insta_node_redaction: Settings,
) -> Result<()> {
    // Fixtures
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);

    let paths = &source.path_list();

    // we use as_path to not depend on the actual tempdir
    let opts = BackupOptions::default()
        .as_path(PathBuf::from_str("test")?)
        .dry_run(true);

    // dry-run backup
    let snap_dry_run = repo.backup(&opts, paths, SnapshotFile::default())?;

    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("dryrun-tar-summary-first", &snap_dry_run);
    });

    // check that repo is still empty
    let snaps = repo.get_all_snapshots()?;
    assert_eq!(snaps.len(), 0);
    assert_eq!(repo.list::<PackId>()?.count(), 0);
    assert_eq!(repo.list::<PackId>()?.count(), 0);

    // first real backup
    let opts = opts.dry_run(false);
    let first_snapshot = repo.backup(&opts, paths, SnapshotFile::default())?;
    assert_eq!(snap_dry_run.tree, first_snapshot.tree);
    let packs: Vec<_> = repo.list::<PackId>()?.collect();

    // tree of first backup
    // re-read index
    let repo = repo.to_indexed_ids()?;
    let tree = repo.node_from_path(first_snapshot.tree, Path::new("test/0/tests"))?;
    let tree = repo.get_tree(&tree.subtree.expect("Sub tree"))?;

    insta_node_redaction.bind(|| {
        assert_with_win("dryrun-tar-tree", tree);
    });

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // second dry-run backup
    let opts = opts.dry_run(true);
    let snap_dry_run = repo.backup(&opts, paths, SnapshotFile::default())?;

    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("dryrun-tar-summary-second", &snap_dry_run);
    });

    // check that no data has been added
    let snaps = repo.get_all_snapshots()?;
    assert_eq!(snaps, vec![first_snapshot]);
    let packs_dry_run: Vec<PackId> = repo.list()?.collect();
    assert_eq!(packs_dry_run, packs);

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // second real backup
    let opts = opts.dry_run(false);
    let second_snapshot = repo.backup(&opts, paths, SnapshotFile::default())?;
    assert_eq!(snap_dry_run.tree, second_snapshot.tree);
    Ok(())
}

#[rstest]
fn test_backup_stdin_command(
    set_up_repo: Result<RepoOpen>,
    insta_snapshotfile_redaction: Settings,
) -> Result<()> {
    // Fixtures
    let repo = set_up_repo?.to_indexed_ids()?;
    let paths = PathList::from_string("-")?;

    let cmd: CommandInput = "echo test".parse()?;
    let opts = BackupOptions::default()
        .stdin_filename("test")
        .stdin_command(cmd);
    // backup data from cmd
    let snapshot = repo.backup(&opts, &paths, SnapshotFile::default())?;
    insta_snapshotfile_redaction.bind(|| {
        assert_with_win("stdin-command-summary", &snapshot);
    });

    // re-read index
    let repo = repo.to_indexed()?;

    // check content
    let node = repo.node_from_snapshot_path("latest:test", |_| true)?;
    let mut content = Vec::new();
    repo.dump(&node, &mut content)?;
    assert_eq!(content, b"test\n");
    Ok(())
}

#[cfg(not(any(windows, target_os = "openbsd")))]
#[rstest]
fn test_backup_excludes_xattr_entries(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::ffi::OsStr;
    use std::fs;

    use rustic_core::{
        LocalSourceFilterOptions, LsOptions, RusticResult,
        repofile::{Metadata, Node, NodeType},
    };

    if !xattr::SUPPORTED_PLATFORM {
        return Ok(());
    }

    let tmp = tempfile::tempdir()?;
    let base = tmp.path();

    fs::write(base.join("keep.txt"), "keep")?;
    fs::create_dir(base.join("keep-dir"))?;
    fs::write(base.join("keep-dir").join("nested.txt"), "nested")?;

    let exclude_file = base.join("exclude.txt");
    fs::write(&exclude_file, "excluded")?;
    xattr::set(&exclude_file, "user.rustic_test_exclude", b"")?;

    let exclude_dir = base.join("exclude-dir");
    fs::create_dir(&exclude_dir)?;
    fs::write(exclude_dir.join("nested.txt"), "nested-excluded")?;
    xattr::set(&exclude_dir, "user.rustic_test_exclude", b"")?;

    let repo = set_up_repo?.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(base.to_path_buf()));

    let filter_opts = LocalSourceFilterOptions::default()
        .exclude_if_xattr(vec!["user.rustic_test_exclude".to_string()]);
    let opts = BackupOptions::default()
        .as_path(PathBuf::from("test"))
        .ignore_filter_opts(filter_opts);

    let snapshot = repo.backup(&opts, &paths, SnapshotFile::default())?;

    let repo = repo.to_indexed_ids()?;
    let mut root_node = Node::new_node(OsStr::new(""), NodeType::Dir, Metadata::default());
    root_node.subtree = Some(snapshot.tree);

    let mut paths: Vec<PathBuf> = repo
        .ls(&root_node, &LsOptions::default())?
        .collect::<RusticResult<Vec<_>>>()?
        .into_iter()
        .map(|(path, _)| path)
        .collect();
    paths.sort();

    assert_with_win("backup-exclude-xattr", &paths);

    Ok(())
}

#[cfg(unix)]
#[rstest]
fn test_backup_unreadable_file_sets_error_count(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::fs::{self, File, Permissions};
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    fs::write(base.join("ok.txt"), "ok")?;
    let secret = base.join("secret.txt");
    fs::write(&secret, "secret")?;
    fs::set_permissions(&secret, Permissions::from_mode(0o000))?;

    if File::open(&secret).is_ok() {
        // e.g. running as root; mode bits are not enforced
        return Ok(());
    }

    let repo = set_up_repo?.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(base.to_path_buf()));
    let opts = BackupOptions::default().as_path(PathBuf::from("test"));
    let snapshot = repo.backup(&opts, &paths, SnapshotFile::default())?;

    let summary = snapshot.summary.as_ref().expect("backup sets a summary");
    assert!(
        summary.error_count >= 1,
        "expected at least one source-file error, got {}",
        summary.error_count
    );
    assert_ne!(snapshot.id, SnapshotFile::default().id);
    assert!(summary.total_files_processed >= 1);

    let loaded = repo.get_snapshot_from_str(&snapshot.id.to_string(), |_| true)?;
    assert_eq!(
        loaded.summary.as_ref().map(|s| s.error_count),
        Some(summary.error_count),
        "error_count should be persisted in the snapshot file when non-zero"
    );

    Ok(())
}

/// A file's size is what the backup read: a command's output, which states no size before it
/// is read, is stored with the size of its content, not 0.
#[test]
fn test_backup_of_a_command_stores_the_size_it_read() -> Result<()> {
    let repo = set_up_repo()?.to_indexed_ids()?;
    let opts = BackupOptions::default()
        .stdin_command("printf hello".parse::<CommandInput>()?)
        .stdin_filename("hello.txt");
    let snapshot = repo.backup(&opts, &PathList::from_string("-")?, SnapshotFile::default())?;

    let repo = repo.to_indexed()?;
    let node = repo.node_from_path(snapshot.tree, Path::new("hello.txt"))?;
    assert_eq!(
        node.content.as_ref().map(Vec::len),
        Some(1),
        "the file's content"
    );
    assert_eq!(node.meta.size, 5, "the file's size");
    Ok(())
}

/// A file a writer empties and fills while backups run is stored with the size of the content
/// each backup read, never 0 beside content as when the size came from the stat before the
/// read. The race is timing-bound, so this runs by hand: without the size taken from the read
/// it found 98 of 200 snapshots whose size was not their content's.
#[test]
#[ignore = "a probe of a race; run by hand"]
fn test_backup_stores_the_size_read_of_a_file_that_changes_while_read() -> Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let repo = set_up_repo()?.to_indexed_ids()?;
    let source = tempfile::tempdir()?;
    let file = source.path().join("growing.txt");
    std::fs::write(&file, b"")?;
    let stop = Arc::new(AtomicBool::new(false));
    #[allow(
        clippy::disallowed_methods,
        reason = "a plain writer thread beside the backups"
    )]
    let writer = {
        let (stop, file) = (stop.clone(), file.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                std::fs::write(&file, b"").unwrap();
                std::fs::write(&file, b"grown").unwrap();
            }
        })
    };
    let paths = PathList::from_iter(Some(source.path().to_path_buf()));
    let mut snapshots = Vec::new();
    for _ in 0..200 {
        snapshots.push(repo.backup(&BackupOptions::default(), &paths, SnapshotFile::default())?);
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    let repo = repo.to_indexed()?;
    let mut wrong = 0;
    for snapshot in &snapshots {
        let node = repo.node_from_path(snapshot.tree, &file)?;
        let read: u64 = node
            .content
            .iter()
            .flatten()
            .map(|id| u64::from(repo.get_index_entry(id).unwrap().data_length()))
            .sum();
        if node.meta.size != read {
            wrong += 1;
        }
    }
    assert_eq!(wrong, 0, "snapshots whose size is not the content's");
    Ok(())
}

/// A backup given the snapshots takes its parent from them, the latest of its group, and reads
/// none from the repository.
#[rstest]
fn test_backup_takes_its_parent_from_the_snapshots_given(
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    let source = tempfile::tempdir()?;
    std::fs::write(source.path().join("file"), "content")?;
    let paths = PathList::from_iter(Some(source.path().to_path_buf()));
    let repo = set_up_repo?.to_indexed_ids()?;
    let opts = BackupOptions::default();
    let first = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let second = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let mut other_group = second.clone();
    other_group.hostname = "another-host".to_string();
    let parents_from = |snapshots: Vec<SnapshotFile>| -> Result<Vec<_>> {
        let opts = opts
            .clone()
            .dry_run(true)
            .parent_opts(ParentOptions::default().snapshots(Some(snapshots)));
        let snap = repo.backup(&opts, &paths, SnapshotFile::default())?;
        Ok(snap.get_parents().to_vec())
    };

    let both = vec![second.clone(), first.clone()];
    assert_eq!(parents_from(both)?, [second.id], "the latest");
    assert_eq!(parents_from(vec![first.clone()])?, [first.id], "none read");
    let others = vec![first.clone(), other_group];
    assert_eq!(parents_from(others)?, [first.id], "of the group");
    assert_eq!(parents_from(Vec::new())?, [], "none given");
    Ok(())
}

/// A file whose times are whole seconds is read again if it changed right before the parent's
/// backup, as one changed right after it can have the same times (rustic-swift #927), but not one
/// dated ahead, which every backup would read. A change time cannot be set, so none is stored here.
#[rstest]
#[case::right_before(0, true)]
#[case::an_hour_before(-3600, false)]
#[case::an_hour_ahead(3600, false)]
fn test_a_change_within_a_whole_second_is_stored(
    set_up_repo: Result<RepoOpen>,
    #[case] seconds_ahead: i64,
    #[case] is_read: bool,
) -> Result<()> {
    let source = tempfile::tempdir()?;
    let file = source.path().join("file");
    let paths = PathList::from_iter(Some(source.path().to_path_buf()));
    let repo = set_up_repo?.to_indexed_ids()?;
    let save_opts = LocalSourceSaveOptions::default().set_ctime(TimeOption::No);
    let opts = BackupOptions::default().ignore_save_opts(save_opts);
    let now = std::time::UNIX_EPOCH.elapsed()?.as_secs();
    let time = std::time::UNIX_EPOCH
        + std::time::Duration::from_secs(now.saturating_add_signed(seconds_ahead));
    let write = |content: &str| -> Result<()> {
        std::fs::write(&file, content)?;
        std::fs::File::options()
            .append(true)
            .open(&file)?
            .set_modified(time)?;
        Ok(())
    };

    write("content 1")?;
    let first = repo.backup(&opts, &paths, SnapshotFile::default())?;
    write("content 2")?;
    let repo = repo.to_indexed_ids()?;
    let second = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let summary = second.summary.unwrap();
    assert_eq!(second.tree != first.tree, is_read);
    assert_eq!(
        (summary.files_changed, summary.files_unmodified),
        if is_read { (1, 0) } else { (0, 1) }
    );
    Ok(())
}

/// A summary counts files and folders as restic does: no link or special file counts as a file or
/// adds to the bytes, and the snapshot's root is no folder (rustic-swift #945). The expected
/// numbers are those of restic 0.20.0.
#[cfg(unix)]
#[rstest]
fn test_backup_counts_as_restic_does(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::os::unix::fs::symlink;

    let source = tempfile::tempdir()?;
    let at = |name: &str| source.path().join(name);
    std::fs::create_dir(at("folder"))?;
    std::fs::write(at("file"), "hello\n")?;
    symlink("file", at("link"))?;
    symlink("nowhere", at("folder/link"))?;
    let made = std::process::Command::new("mkfifo")
        .arg(at("fifo"))
        .status()?;
    assert!(made.success(), "mkfifo");

    let mut repo = Some(set_up_repo?);
    let paths = PathList::from_iter(Some(source.path().to_path_buf()));
    let opts = BackupOptions::default().as_path(PathBuf::from("/a/b"));
    let mut counts = || -> Result<_> {
        let indexed = repo.take().unwrap().to_indexed_ids()?;
        let snap = indexed.backup(&opts, &paths, SnapshotFile::default())?;
        repo = Some(indexed.drop_index());
        let s = snap.summary.unwrap();
        Ok((
            [s.files_new, s.files_changed, s.files_unmodified],
            [s.dirs_new, s.dirs_changed, s.dirs_unmodified],
            [
                s.total_files_processed,
                s.total_bytes_processed,
                s.total_dirs_processed,
            ],
        ))
    };

    assert_eq!(counts()?, ([1, 0, 0], [3, 0, 0], [1, 6, 3]), "first");
    assert_eq!(counts()?, ([0, 0, 1], [0, 0, 3], [1, 6, 3]), "unchanged");
    std::fs::remove_file(at("link"))?;
    symlink("folder", at("link"))?;
    assert_eq!(
        counts()?,
        ([0, 0, 1], [0, 2, 1], [1, 6, 3]),
        "a link changed"
    );
    std::fs::write(at("file"), "hello you\n")?;
    assert_eq!(
        counts()?,
        ([0, 1, 0], [0, 2, 1], [1, 10, 3]),
        "a file changed"
    );
    std::fs::remove_file(at("file"))?;
    symlink("fifo", at("file"))?;
    assert_eq!(
        counts()?,
        ([0, 0, 0], [0, 2, 1], [0, 0, 3]),
        "a file became a link"
    );
    Ok(())
}
