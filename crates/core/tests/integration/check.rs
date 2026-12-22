use anyhow::Result;
use insta::assert_debug_snapshot;
use rstest::rstest;
use tempfile::tempdir;

use rustic_core::CheckOptions;

use crate::{repo_from_fixture, tar_gz_testdata};

#[rstest]
#[case("repo-data-missing.tar.gz")]
#[case("repo-duplicates.tar.gz")]
// #[case("repo-index-missing-blob.tar.gz")] TODO: Activate when paths are identical for unix/windows
#[case("repo-index-missing.tar.gz")]
#[case("repo-mixed.tar.gz")]
#[case("repo-obsolete-index.tar.gz")]
#[case("repo-unreferenced-data.tar.gz")]
#[case("repo-unused-data-missing.tar.gz")]
fn test_check(#[case] repo_file: &str) -> Result<()> {
    // unpack repo
    let dir = tempdir()?;
    let repo = repo_from_fixture(&dir, repo_file)?;

    let opts = CheckOptions::default().read_data(true);
    let check_results = repo.check(opts)?;
    assert_debug_snapshot!(repo_file, check_results);

    Ok(())
}

/// A repository index file that differs from its cached copy is reported, since the check compares
/// the cache with the repository and not with itself (rustic-rs/rustic_core#678).
#[rstest]
fn test_check_reports_a_repository_file_that_differs_from_its_cached_copy(
    tar_gz_testdata: Result<crate::TestSource>,
) -> Result<()> {
    use std::sync::Arc;

    use rustic_core::{
        BackupOptions, ConfigOptions, Credentials, FileType, KeyOptions, ReadBackend, Repository,
        RepositoryBackends, RepositoryOptions, WriteBackend,
        repofile::{MasterKey, SnapshotFile},
    };
    use rustic_testing::backend::in_memory_backend::InMemoryBackend;

    let source = tar_gz_testdata?;
    let cache = tempdir()?;
    let be = Arc::new(InMemoryBackend::new());
    let repo = Repository::new(
        &RepositoryOptions::default().cache_dir(cache.path().to_path_buf()),
        &RepositoryBackends::new(be.clone(), None),
    )?
    .init(
        &Credentials::Masterkey(MasterKey::new()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?
    .to_indexed_ids()?;
    let _ = repo.backup(
        &BackupOptions::default(),
        &source.path_list(),
        SnapshotFile::default(),
    )?;
    let repo = repo.drop_index();
    assert!(repo.check(CheckOptions::default())?.is_ok().is_ok());

    // the same size, as a flipped bit leaves it
    let index = be.list(FileType::Index)?[0];
    let mut bytes = be.read_full(FileType::Index, &index)?.to_vec();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    be.remove(FileType::Index, &index, false)?;
    be.write_bytes(FileType::Index, &index, false, bytes.into())?;

    let results = repo.check(CheckOptions::default())?;

    assert!(
        format!("{results:?}").contains("CacheMismatch"),
        "{results:?}"
    );
    Ok(())
}

/// A local repository with one snapshot whose tree pack is cut to one byte, checked with a cold
/// cache or none. The pack's id, what check returned (`None` when it did not return within 60 s)
/// and whether the cache holds a copy of the pack afterwards.
fn check_with_a_truncated_tree_pack(cached: bool) -> Result<(String, Option<String>, bool)> {
    use std::{fs, sync::Arc, sync::mpsc, thread, time::Duration};

    use rustic_backend::LocalBackend;
    use rustic_core::{
        BackupOptions, ConfigOptions, Credentials, KeyOptions, PathList, Repository,
        RepositoryBackends, RepositoryOptions,
        repofile::{BlobType, IndexFile, MasterKey, SnapshotFile},
    };

    let dir = tempdir()?;
    let repo_dir = dir.path().join("repo");
    let source = tempdir()?;
    fs::create_dir(source.path().join("sub"))?;
    fs::write(source.path().join("sub/file.txt"), b"content")?;
    let key = MasterKey::new();
    let backends = || -> Result<RepositoryBackends> {
        Ok(RepositoryBackends::new(
            Arc::new(LocalBackend::new(repo_dir.to_str().unwrap(), None)?),
            None,
        ))
    };
    let uncached = RepositoryOptions::default().no_cache(true);
    let _ = Repository::new(&uncached, &backends()?)?
        .init(
            &Credentials::Masterkey(key.clone()),
            &KeyOptions::default(),
            &ConfigOptions::default(),
        )?
        .to_indexed_ids()?
        .backup(
            &BackupOptions::default(),
            &PathList::from_iter(Some(source.path().to_path_buf())),
            SnapshotFile::default(),
        )?;

    let repo =
        Repository::new(&uncached, &backends()?)?.open(&Credentials::Masterkey(key.clone()))?;
    let mut tree_packs = Vec::new();
    for file in repo.stream_files::<IndexFile>()? {
        for pack in file?.1.packs {
            if pack.blob_type() == BlobType::Tree {
                tree_packs.push(pack.id);
            }
        }
    }
    assert_eq!(tree_packs.len(), 1);
    let hex = tree_packs[0].to_hex().to_string();
    let path = repo_dir.join("data").join(&hex[0..2]).join(&hex);
    fs::write(&path, &fs::read(&path)?[..1])?;

    // a cold cache, so the tree read misses it and reads the whole pack
    let cache = tempdir()?;
    let opts = if cached {
        RepositoryOptions::default().cache_dir(cache.path().to_path_buf())
    } else {
        uncached
    };
    let repo = Repository::new(&opts, &backends()?)?.open(&Credentials::Masterkey(key))?;

    let (tx, rx) = mpsc::channel();
    #[allow(
        clippy::disallowed_methods,
        reason = "a plain thread, so the test can time out the call"
    )]
    let _ = thread::spawn(move || {
        let results = repo
            .check(CheckOptions::default())
            .map_or_else(|err| format!("check failed: {err}"), |r| format!("{r:?}"));
        _ = tx.send(results);
    });
    let results = rx.recv_timeout(Duration::from_secs(60)).ok();
    let cached_copy = walkdir(cache.path()).iter().any(|p| p.ends_with(&hex));
    Ok((hex, results, cached_copy))
}

/// Every file below `dir`.
fn walkdir(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(walkdir(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// A tree pack shorter than its index entry is reported, and check returns: a tree read through
/// the cache must not panic a tree loader and leave the walk waiting forever. Without a cache the
/// backend's short read is the error.
#[rstest]
#[case::cached(true)]
#[case::uncached(false)]
fn test_check_reports_a_truncated_tree_pack_and_returns(#[case] cached: bool) -> Result<()> {
    let (pack, results, cached_copy) = check_with_a_truncated_tree_pack(cached)?;

    let results = results.expect("check returned within 60 s");
    assert!(results.contains(&pack), "{results}");
    assert!(results.contains("ErrorCheckingTrees"), "{results}");
    assert!(!cached_copy, "the truncated pack was cached");
    Ok(())
}

/// A repository where a client whose index predates another client's prune backed up again,
/// reusing blobs that only the packs the prune marked hold. The backend, the client and the
/// marked packs.
fn backup_reusing_marked_packs() -> Result<(
    std::sync::Arc<rustic_testing::backend::in_memory_backend::InMemoryBackend>,
    rustic_core::Repository<rustic_core::OpenStatus>,
    Vec<rustic_core::repofile::IndexPack>,
)> {
    use std::{fs, sync::Arc};

    use rustic_core::{
        BackupOptions, ConfigOptions, Credentials, KeyOptions, PathList, PruneOptions, Repository,
        RepositoryBackends, RepositoryOptions,
        repofile::{IndexFile, MasterKey, SnapshotFile},
    };
    use rustic_testing::backend::in_memory_backend::InMemoryBackend;

    let be = Arc::new(InMemoryBackend::new());
    let backends = RepositoryBackends::new(be.clone(), None);
    let key = MasterKey::new();
    let opts = RepositoryOptions::default().no_cache(true);
    let open = || Repository::new(&opts, &backends)?.open(&Credentials::Masterkey(key.clone()));
    let _ = Repository::new(&opts, &backends)?.init(
        &Credentials::Masterkey(key.clone()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?;
    let source = tempdir()?;
    fs::create_dir(source.path().join("sub"))?;
    fs::write(source.path().join("sub/file.txt"), b"content")?;
    let paths = PathList::from_iter(Some(source.path().to_path_buf()));
    let first = open()?.to_indexed_ids()?.backup(
        &BackupOptions::default(),
        &paths,
        SnapshotFile::default(),
    )?;

    // client 1 loads the index
    let client_1 = open()?.to_indexed_ids()?;

    // client 2 forgets the snapshot and prunes, which marks its packs
    let client_2 = open()?;
    client_2.delete_snapshots(&[first.id])?;
    let prune = PruneOptions::default();
    let plan = client_2.prune_plan(&prune)?;
    client_2.prune(&prune, plan)?;
    let mut marked = Vec::new();
    for file in open()?.stream_files::<IndexFile>()? {
        let (_, file) = file?;
        marked.extend(file.packs_to_delete);
        marked.extend(file.packs_to_recover);
    }
    assert!(!marked.is_empty(), "prune marked the packs");

    // client 1 backs up the same data with one file more, reusing the marked blobs
    fs::write(source.path().join("new.txt"), b"new")?;
    let _ = client_1.backup(&BackupOptions::default(), &paths, SnapshotFile::default())?;
    Ok((be, open()?, marked))
}

/// Blobs that only a marked pack holds are in the index check uses, as in the one every other
/// read uses: check finds nothing wrong.
#[test]
fn test_check_accepts_blobs_that_only_a_marked_pack_holds() -> Result<()> {
    let (_, repo, _) = backup_reusing_marked_packs()?;

    let results = repo.check(CheckOptions::default().read_data(true))?;

    assert!(results.is_ok().is_ok(), "{results:?}");
    Ok(())
}

/// Read data reads a marked pack holding blobs in use.
#[test]
fn test_check_reads_a_marked_pack_holding_blobs_in_use() -> Result<()> {
    use rustic_core::{FileType, ReadBackend, WriteBackend, repofile::BlobType};

    let (be, repo, marked) = backup_reusing_marked_packs()?;
    let data = marked
        .iter()
        .find(|p| p.blob_type() == BlobType::Data)
        .expect("a marked data pack");
    let mut bytes = be.read_full(FileType::Pack, &data.id)?.to_vec();
    for blob in &data.blobs {
        bytes[blob.location.offset as usize] ^= 0xff;
    }
    be.remove(FileType::Pack, &data.id, false)?;
    be.write_bytes(FileType::Pack, &data.id, false, bytes.into())?;

    let results = repo.check(CheckOptions::default().read_data(true))?;

    let reported = format!("{results:?}");
    assert!(
        reported.contains(&data.id.to_hex().to_string()),
        "the damaged marked pack is not reported: {reported}"
    );
    Ok(())
}

/// A snapshot whose trees fail to load does not end the check of every other snapshot, nor its
/// data read: restic reports the tree error and still reads the packs.
#[test]
fn test_check_goes_on_after_a_tree_that_fails_to_load() -> Result<()> {
    use std::{collections::BTreeSet, fs, sync::Arc};

    use rustic_core::{
        BackupOptions, ConfigOptions, Credentials, FileType, Id, KeyOptions, PathList, ReadBackend,
        Repository, RepositoryBackends, RepositoryOptions, WriteBackend,
        repofile::{BlobType, IndexFile, IndexPack, MasterKey, SnapshotFile},
    };
    use rustic_testing::backend::in_memory_backend::InMemoryBackend;

    let be = Arc::new(InMemoryBackend::new());
    let backends = RepositoryBackends::new(be.clone(), None);
    let key = MasterKey::new();
    let opts = RepositoryOptions::default().no_cache(true);
    let open = || Repository::new(&opts, &backends)?.open(&Credentials::Masterkey(key.clone()));
    let _ = Repository::new(&opts, &backends)?.init(
        &Credentials::Masterkey(key.clone()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?;
    let index_packs = || -> Result<Vec<IndexPack>> {
        let mut packs = Vec::new();
        for file in open()?.stream_files::<IndexFile>()? {
            packs.extend(file?.1.packs);
        }
        Ok(packs)
    };
    // backs up a folder with `sub/file.txt` holding `content`, and returns its new pack of `tpe`
    let backup = |content: &[u8], tpe: BlobType| -> Result<IndexPack> {
        let before: BTreeSet<Id> = be.list(FileType::Pack)?.into_iter().collect();
        let source = tempdir()?;
        fs::create_dir(source.path().join("sub"))?;
        fs::write(source.path().join("sub/file.txt"), content)?;
        let _ = open()?.to_indexed_ids()?.backup(
            &BackupOptions::default(),
            &PathList::from_iter(Some(source.path().to_path_buf())),
            SnapshotFile::default(),
        )?;
        let mut added: Vec<_> = index_packs()?
            .into_iter()
            .filter(|p| !before.contains(&p.id) && p.blob_type() == tpe)
            .collect();
        assert_eq!(added.len(), 1);
        Ok(added.remove(0))
    };
    // flips the first byte of every blob of a pack
    let damage = |pack: &IndexPack| -> Result<()> {
        let mut bytes = be.read_full(FileType::Pack, &pack.id)?.to_vec();
        for blob in &pack.blobs {
            bytes[blob.location.offset as usize] ^= 0xff;
        }
        be.remove(FileType::Pack, &pack.id, false)?;
        be.write_bytes(FileType::Pack, &pack.id, false, bytes.into())?;
        Ok(())
    };

    let tree_pack_a = backup(b"a", BlobType::Tree)?;
    let data_pack_b = backup(b"b", BlobType::Data)?;
    damage(&tree_pack_a)?;
    damage(&data_pack_b)?;

    let results = open()?.check(CheckOptions::default().read_data(true))?;

    let reported = format!("{results:?}");
    assert!(reported.contains("ErrorCheckingTrees"), "{reported}");
    assert!(
        reported.contains(&data_pack_b.id.to_hex().to_string()),
        "the damaged data pack of the healthy snapshot is not reported: {reported}"
    );
    Ok(())
}
