use std::{fs, path::PathBuf, str::FromStr, sync::Arc};

#[cfg(not(windows))]
use std::os::unix::fs::MetadataExt;

use anyhow::Result;
use pretty_assertions::assert_eq;
use rstest::rstest;
use tempfile::tempdir;

use rustic_core::{
    BackupOptions, ConfigOptions, Credentials, FileType, IndexedFull, KeyOptions, LocalDestination,
    LsOptions, MetadataStep, PathList, ReadBackend, Repository, RepositoryBackends,
    RepositoryOptions, RestoreOptions, WriteBackend,
    repofile::{MasterKey, SnapshotFile},
};
use rustic_testing::backend::in_memory_backend::InMemoryBackend;

use super::{RepoOpen, TestSource, set_up_repo, tar_gz_testdata};

#[rstest]
#[cfg(not(windows))]
fn test_restore_preserves_hardlinks(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);

    let opts = BackupOptions::default().as_path(PathBuf::from_str("test")?);
    let _snapshot = repo.backup(&opts, &source.path_list(), SnapshotFile::default())?;

    let repo = repo.to_indexed()?;
    let node = repo.node_from_snapshot_path("latest", |_| true)?;
    let ls_opts = LsOptions::default();
    let ls = repo.ls(&node, &ls_opts)?;

    let restore_dir = tempdir()?;
    let dest = LocalDestination::new(
        restore_dir
            .path()
            .to_str()
            .expect("restore path is valid utf-8"),
        true,
        !node.is_dir(),
    )?;
    let restore_opts = RestoreOptions::default();
    let restore = || -> Result<()> {
        let plan = repo.prepare_restore(&restore_opts, ls.clone(), &dest, false)?;
        repo.restore(plan, &restore_opts, ls.clone(), &dest)?;
        Ok(())
    };
    restore()?;

    let hardlink = restore_dir.path().join("test/0/tests/testfile-hardlink");
    let linked = restore_dir.path().join("test/0/tests/testfile");
    let symlink = restore_dir.path().join("test/0/tests/testfile-symlink");

    let hardlink_meta = fs::metadata(&hardlink)?;
    let linked_meta = fs::metadata(&linked)?;
    assert_eq!(hardlink_meta.dev(), linked_meta.dev());
    assert_eq!(hardlink_meta.ino(), linked_meta.ino());
    assert_eq!(hardlink_meta.nlink(), 2);
    assert_eq!(linked_meta.nlink(), 2);
    assert_eq!(fs::read_to_string(&hardlink)?, fs::read_to_string(&linked)?);
    assert_eq!(fs::read_link(&symlink)?, PathBuf::from("testfile"));

    restore()?;
    assert_eq!(fs::metadata(&hardlink)?.ino(), linked_meta.ino());

    fs::remove_file(&hardlink)?;
    fs::write(&hardlink, "stale")?;
    restore()?;
    assert_eq!(fs::metadata(&hardlink)?.ino(), linked_meta.ino());

    Ok(())
}

/// Back up a directory containing `a.txt` with content "hello" as `test`
fn backup_hello(repo: RepoOpen) -> Result<Repository<impl IndexedFull>> {
    let src = tempdir()?;
    fs::write(src.path().join("a.txt"), "hello")?;
    let repo = repo.to_indexed_ids()?;
    let opts = BackupOptions::default().as_path(PathBuf::from("test"));
    let paths = PathList::from_iter(Some(src.path().to_path_buf()));
    _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    Ok(repo.to_indexed()?)
}

/// Restore `snap_path` into `dir`
fn restore_into<S: IndexedFull>(
    repo: &Repository<S>,
    snap_path: &str,
    dir: &std::path::Path,
) -> Result<()> {
    let node = repo.node_from_snapshot_path(snap_path, |_| true)?;
    let ls = repo.ls(&node, &LsOptions::default())?;
    let dest = LocalDestination::new(dir.to_str().unwrap(), true, !node.is_dir())?;
    let opts = RestoreOptions::default();
    let plan = repo.prepare_restore(&opts, ls.clone(), &dest, false)?;
    repo.restore(plan, &opts, ls, &dest)?;
    Ok(())
}

#[test]
fn test_restore_damaged_pack_returns_error() -> Result<()> {
    let be = Arc::new(InMemoryBackend::new());
    let backends = RepositoryBackends::new(be.clone(), None);
    let repo = Repository::new(&RepositoryOptions::default().no_cache(true), &backends)?.init(
        &Credentials::Masterkey(MasterKey::new()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?;
    let repo = backup_hello(repo)?;

    // damage the data blob of a.txt, keeping the length of its pack
    let node = repo.node_from_snapshot_path("latest:test/a.txt", |_| true)?;
    let entry = repo.get_index_entry(&node.content.unwrap()[0])?;
    let mut pack = be.read_full(FileType::Pack, &entry.pack)?.to_vec();
    pack[usize::try_from(entry.location.offset + entry.location.length / 2)?] ^= 0xff;
    be.remove(FileType::Pack, &entry.pack, false)?;
    be.write_bytes(FileType::Pack, &entry.pack, false, pack.into())?;

    let restore_dir = tempdir()?;
    assert!(restore_into(&repo, "latest:test", restore_dir.path()).is_err());
    Ok(())
}

#[cfg(unix)]
#[rstest]
fn test_restore_over_read_only_file_returns_error(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::fs::{OpenOptions, Permissions};
    use std::os::unix::fs::PermissionsExt;

    let repo = backup_hello(set_up_repo?)?;

    let restore_dir = tempdir()?;
    let file = restore_dir.path().join("a.txt");
    fs::write(&file, "old")?;
    fs::set_permissions(&file, Permissions::from_mode(0o444))?;
    fs::set_permissions(restore_dir.path(), Permissions::from_mode(0o555))?;

    // e.g. running as root; mode bits are not enforced
    let writable = OpenOptions::new().write(true).open(&file).is_ok();
    let res = (!writable).then(|| restore_into(&repo, "latest:test", restore_dir.path()));

    fs::set_permissions(restore_dir.path(), Permissions::from_mode(0o755))?;
    if let Some(res) = res {
        assert!(res.is_err());
    }
    Ok(())
}

/// 1 MiB no compressor shrinks, then 24 MiB of zeros: the chunker cuts a run of zeros only at
/// its 8 MiB limit, so at least two blobs are all zeros, wherever the cut before them falls.
fn data_then_zeros() -> Vec<u8> {
    let mut seed: u64 = 1;
    let mut bytes: Vec<u8> = (0..1 << 20)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed.to_le_bytes()[0]
        })
        .collect();
    bytes.resize(25 << 20, 0);
    bytes
}

/// A sparse restore leaves a blob that is all zeros as a hole in a file it creates, and writes
/// it to a file already at its path, whose old bytes would otherwise stay where the snapshot
/// has zeros, as restic writes it (rustic-rs/rustic_core#681).
#[cfg(unix)]
#[rstest]
fn test_sparse_restore_writes_zeros_over_an_existing_file(
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    use rustic_core::SparseRestore;

    let src = tempdir()?;
    let content = data_then_zeros();
    fs::write(src.path().join("f"), &content)?;
    let repo = set_up_repo?.to_indexed_ids()?;
    let opts = BackupOptions::default().as_path(PathBuf::from("test"));
    let paths = PathList::from_iter(Some(src.path().to_path_buf()));
    _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let repo = repo.to_indexed()?;

    let restore = |dir: &std::path::Path| -> Result<()> {
        let node = repo.node_from_snapshot_path("latest:test", |_| true)?;
        let ls = repo.ls(&node, &LsOptions::default())?;
        let dest = LocalDestination::new(dir.to_str().unwrap(), true, false)?;
        let opts = RestoreOptions::default().sparse(SparseRestore::ByContent);
        let plan = repo.prepare_restore(&opts, ls.clone(), &dest, false)?;
        repo.restore(plan, &opts, ls, &dest)?;
        Ok(())
    };

    let fresh = tempdir()?;
    restore(fresh.path())?;
    let restored = fresh.path().join("f");
    assert!(fs::read(&restored)? == content);
    // st_blocks counts 512-byte units
    assert!(fs::metadata(&restored)?.blocks() * 512 < content.len() as u64 / 2);

    for old_len in [content.len(), content.len() + (1 << 20)] {
        let over = tempdir()?;
        fs::write(over.path().join("f"), vec![0xff; old_len])?;
        restore(over.path())?;
        assert!(
            fs::read(over.path().join("f"))? == content,
            "over {old_len} bytes"
        );
    }
    Ok(())
}

/// A file node of size 0 that has content, as an archiver that read more than it stated wrote
/// one, is restored with its content over an empty file at its path, with and without
/// `verify_existing`, and also where the empty file has the node's modification time: neither
/// the empty-file shortcut nor the size and time comparison may keep it.
#[rstest]
fn test_restore_writes_the_content_of_a_size_0_node_over_an_empty_file(
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    use rustic_core::repofile::Node;
    let repo = backup_hello(set_up_repo?)?;
    let node = repo.node_from_snapshot_path("latest:test", |_| true)?;
    let sized_0 = || -> Result<Vec<_>> {
        Ok(repo
            .ls(&node, &LsOptions::default())?
            .map(|item| {
                item.map(|(path, mut node): (PathBuf, Node)| {
                    if node.is_file() {
                        node.meta.size = 0;
                    }
                    (path, node)
                })
            })
            .collect())
    };
    let mtime = repo
        .node_from_snapshot_path("latest:test/a.txt", |_| true)?
        .meta
        .mtime
        .expect("the file has a modification time");

    let mut kept_empty = Vec::new();
    for (verify_existing, same_mtime) in [(false, false), (true, false), (false, true)] {
        let target = tempdir()?;
        let file = target.path().join("a.txt");
        fs::write(&file, b"")?;
        if same_mtime {
            fs::File::options()
                .write(true)
                .open(&file)?
                .set_modified(std::time::SystemTime::try_from(mtime)?)?;
        }
        let dest = LocalDestination::new(target.path().to_str().unwrap(), true, false)?;
        let opts = RestoreOptions::default().verify_existing(verify_existing);
        let plan = repo.prepare_restore(&opts, sized_0()?.into_iter(), &dest, false)?;
        repo.restore(plan, &opts, sized_0()?.into_iter(), &dest)?;
        if fs::read(&file)? != b"hello" {
            kept_empty.push(format!(
                "verify_existing {verify_existing}, same mtime {same_mtime}"
            ));
        }
    }
    assert!(
        kept_empty.is_empty(),
        "the empty file was kept with {kept_empty:?}"
    );
    Ok(())
}

/// A restore over entries that already match their snapshot sets none of their metadata again, so
/// their change time, which a backup compares, stays as it was; an entry whose mode or
/// modification time differs still gets the snapshot's.
#[cfg(unix)]
#[rstest]
fn test_restore_leaves_matching_metadata_unset(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime};

    let repo = backup_hello(set_up_repo?)?;
    let restore_dir = tempdir()?;
    restore_into(&repo, "latest:test", restore_dir.path())?;
    let file = restore_dir.path().join("a.txt");
    let changed = |path: &std::path::Path| -> Result<(i64, i64)> {
        let meta = fs::symlink_metadata(path)?;
        Ok((meta.ctime(), meta.ctime_nsec()))
    };
    let before = (changed(&file)?, changed(restore_dir.path())?);
    std::thread::sleep(Duration::from_millis(20));

    restore_into(&repo, "latest:test", restore_dir.path())?;
    assert_eq!((changed(&file)?, changed(restore_dir.path())?), before);

    let mode = fs::metadata(&file)?.permissions().mode() & 0o7777;
    let mtime = fs::metadata(&file)?.modified()?;
    fs::set_permissions(
        &file,
        fs::Permissions::from_mode(if mode == 0o600 { 0o640 } else { 0o600 }),
    )?;
    fs::File::options()
        .write(true)
        .open(&file)?
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000))?;
    restore_into(&repo, "latest:test", restore_dir.path())?;
    assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o7777, mode);
    assert_eq!(fs::metadata(&file)?.modified()?, mtime);
    Ok(())
}

/// The names of the files `restore` reports finished to the destination's observer, sorted,
/// each as often as it was reported.
fn restore_reporting<S: IndexedFull>(
    repo: &Repository<S>,
    dir: &std::path::Path,
) -> (Result<()>, Vec<String>) {
    let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
    let result = (|| {
        let node = repo.node_from_snapshot_path("latest:test", |_| true)?;
        let ls = repo.ls(&node, &LsOptions::default())?;
        let dest = LocalDestination::new(dir.to_str().unwrap(), true, false)?.with_file_restored({
            let reported = Arc::clone(&reported);
            move |path| {
                reported
                    .lock()
                    .unwrap()
                    .push(path.file_name().unwrap().to_string_lossy().into_owned());
            }
        });
        let opts = RestoreOptions::default();
        let plan = repo.prepare_restore(&opts, ls.clone(), &dest, false)?;
        repo.restore(plan, &opts, ls, &dest)?;
        Ok(())
    })();
    let mut reported = reported.lock().unwrap().clone();
    reported.sort();
    (result, reported)
}

/// A destination's observer hears of each file once, when the restore has written the last of
/// its contents or created it empty, and of no file the restore leaves as it was or could not
/// write.
#[cfg(unix)]
#[rstest]
fn test_restore_reports_each_file_it_finishes(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::fs::{OpenOptions, Permissions};
    use std::os::unix::fs::PermissionsExt;

    let src = tempdir()?;
    let mut seed: u64 = 7;
    let big: Vec<u8> = (0..3 << 20)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed.to_le_bytes()[0]
        })
        .collect();
    fs::write(src.path().join("big.bin"), &big)?;
    fs::write(src.path().join("small.txt"), "hello")?;
    fs::write(src.path().join("empty"), "")?;
    let repo = set_up_repo?.to_indexed_ids()?;
    let opts = BackupOptions::default().as_path(PathBuf::from("test"));
    let paths = PathList::from_iter(Some(src.path().to_path_buf()));
    _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let repo = repo.to_indexed()?;

    let fresh = tempdir()?;
    let (result, reported) = restore_reporting(&repo, fresh.path());
    result?;
    assert_eq!(reported, ["big.bin", "empty", "small.txt"]);

    let (result, reported) = restore_reporting(&repo, fresh.path());
    result?;
    assert!(
        reported.is_empty(),
        "a file already restored is left as it is: {reported:?}"
    );

    let refusing = tempdir()?;
    let file = refusing.path().join("small.txt");
    fs::write(&file, "old")?;
    fs::set_permissions(&file, Permissions::from_mode(0o444))?;
    // e.g. running as root; mode bits are not enforced
    if OpenOptions::new().write(true).open(&file).is_ok() {
        return Ok(());
    }
    let (result, reported) = restore_reporting(&repo, refusing.path());
    assert!(result.is_err(), "the read-only file fails the restore");
    assert!(
        !reported.contains(&"small.txt".to_string()),
        "the file it could not write: {reported:?}"
    );
    for name in &reported {
        assert_eq!(
            fs::read(refusing.path().join(name))?,
            fs::read(src.path().join(name))?,
            "{name} is complete"
        );
    }
    Ok(())
}

/// A destination's observer hears of each step of an entry's metadata that failed, with the
/// operating system's error number, and of nothing where all was set.
#[cfg(target_os = "macos")]
#[rstest]
fn test_restore_reports_metadata_it_could_not_set(set_up_repo: Result<RepoOpen>) -> Result<()> {
    use std::{os::unix::fs::PermissionsExt, process::Command};

    let repo = backup_hello(set_up_repo?)?;
    let restore = |dir: &std::path::Path| -> Result<Vec<(PathBuf, MetadataStep, Option<i32>)>> {
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let node = repo.node_from_snapshot_path("latest:test", |_| true)?;
        let ls = repo.ls(&node, &LsOptions::default())?;
        let dest =
            LocalDestination::new(dir.to_str().unwrap(), true, false)?.with_metadata_failed({
                let reported = Arc::clone(&reported);
                move |path, step, errno| {
                    reported
                        .lock()
                        .unwrap()
                        .push((path.to_path_buf(), step, errno));
                }
            });
        let opts = RestoreOptions::default().no_ownership(true);
        let plan = repo.prepare_restore(&opts, ls.clone(), &dest, false)?;
        repo.restore(plan, &opts, ls, &dest)?;
        let reported = reported.lock().unwrap().clone();
        Ok(reported)
    };

    let dir = tempdir()?;
    assert_eq!(restore(dir.path())?, []);

    let file = dir.path().join("a.txt");
    let mode = fs::metadata(&file)?.permissions().mode() & 0o7777;
    fs::set_permissions(&file, fs::Permissions::from_mode(mode ^ 0o040))?;
    let flag = |flag: &str| Command::new("chflags").arg(flag).arg(&file).status();
    assert!(flag("uchg")?.success());
    let reported = restore(dir.path());
    assert!(flag("nouchg")?.success());
    // EPERM
    assert_eq!(
        reported?,
        [(PathBuf::from("a.txt"), MetadataStep::Permissions, Some(1))]
    );
    Ok(())
}

/// A file and a folder whose stored mode denies their owner writing come back with their
/// extended attributes, and so does a writable one the destination holds read-only.
#[cfg(target_os = "macos")]
#[rstest]
fn test_restore_sets_extended_attributes_of_read_only_entries(
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    const NAME: &str = "user.rustic-test";
    let entries = [
        ("file", 0o400),
        ("dir", 0o500),
        ("dir/inner", 0o444),
        ("writable", 0o644),
        ("writable_dir", 0o755),
    ];
    let set_mode =
        |path: PathBuf, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode));
    // a folder its owner may not write cannot be removed with its contents
    let open = |dir: &std::path::Path| set_mode(dir.join("dir"), 0o700);

    let src = tempdir()?;
    fs::create_dir(src.path().join("dir"))?;
    fs::create_dir(src.path().join("writable_dir"))?;
    for name in ["file", "dir/inner", "writable"] {
        fs::write(src.path().join(name), name)?;
    }
    for (name, mode) in entries {
        xattr::set(src.path().join(name), NAME, b"stored")?;
        set_mode(src.path().join(name), mode)?;
    }
    let repo = set_up_repo?.to_indexed_ids()?;
    let opts = BackupOptions::default().as_path(PathBuf::from("test"));
    let paths = PathList::from_iter(Some(src.path().to_path_buf()));
    _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let repo = repo.to_indexed()?;

    let dir = tempdir()?;
    let check = |case: &str| -> Result<()> {
        for (name, mode) in entries {
            let (stored, path) = (src.path().join(name), dir.path().join(name));
            let (stored, found) = (fs::metadata(stored)?, fs::metadata(&path)?);
            assert_eq!(
                xattr::get(&path, NAME)?.as_deref(),
                Some(&b"stored"[..]),
                "{case}: {name}"
            );
            assert_eq!(found.permissions().mode() & 0o7777, mode, "{case}: {name}");
            assert_eq!(found.modified()?, stored.modified()?, "{case}: {name}");
        }
        Ok(())
    };
    let created = restore_into(&repo, "latest:test", dir.path()).and_then(|()| check("created"));

    for name in ["writable", "writable_dir"] {
        xattr::set(dir.path().join(name), NAME, b"changed")?;
        set_mode(dir.path().join(name), 0o500)?;
    }
    let changed = restore_into(&repo, "latest:test", dir.path()).and_then(|()| check("read-only"));

    open(src.path())?;
    open(dir.path())?;
    created?;
    changed
}

#[rstest]
#[cfg(target_os = "macos")]
fn restore_gives_back_a_long_resource_fork_whole(set_up_repo: Result<RepoOpen>) -> Result<()> {
    const FORK: &str = "..namedfork/rsrc";
    let whole: Vec<u8> = (0..3_000_000_u32).map(|i| (i % 251) as u8).collect();

    let src = tempdir()?;
    fs::write(src.path().join("file"), "contents")?;
    fs::write(src.path().join("file").join(FORK), &whole)?;
    let repo = set_up_repo?.to_indexed_ids()?;
    let opts = BackupOptions::default().as_path(PathBuf::from("test"));
    let paths = PathList::from_iter(Some(src.path().to_path_buf()));
    _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let repo = repo.to_indexed()?;

    let dir = tempdir()?;
    let fork = dir.path().join("file").join(FORK);
    restore_into(&repo, "latest:test", dir.path())?;
    assert!(fs::read(&fork)? == whole, "created");

    let mut changed = whole.clone();
    changed[2_000_000] ^= 1;
    fs::write(&fork, changed)?;
    restore_into(&repo, "latest:test", dir.path())?;
    assert!(fs::read(&fork)? == whole, "changed past its start");
    Ok(())
}
