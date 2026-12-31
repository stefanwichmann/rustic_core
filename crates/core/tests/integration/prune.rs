use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use std::{fs, path::PathBuf};

use anyhow::Result;
use bytes::Bytes;
use bytesize::ByteSize;
use jiff::{Span, Timestamp};
use rstest::rstest;

use rustic_core::repofile::MasterKey;
use rustic_core::{
    BackupOptions, BytesList, CheckOptions, ConfigOptions, Credentials, ErrorKind, FileType, Id,
    KeyOptions, LimitOption, PathList, PruneOptions, ReadBackend, RepairIndexOptions, Repository,
    RepositoryBackends, RepositoryOptions, RusticError, RusticResult, WriteBackend,
    repofile::{Chunker, IndexFile, SnapshotFile},
};
use rustic_core::{LocalDestination, LsOptions, RestoreOptions};
use rustic_testing::backend::in_memory_backend::InMemoryBackend;
use tempfile::tempdir;

use super::{RepoOpen, TestSource, set_up_repo, tar_gz_testdata};

#[rstest]
fn test_prune(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
    #[values(
        ConfigOptions::default(),
        ConfigOptions::default()
        .set_chunker(Chunker::FixedSize)
        .set_chunk_size(ByteSize::b(100))
    )]
    opts: ConfigOptions,
    #[values(true, false)] instant_delete: bool,
    #[values(
        LimitOption::Percentage(0),
        LimitOption::Percentage(50),
        LimitOption::Unlimited
    )]
    max_unused: LimitOption,
    #[values(true, false)] fast_repack: bool,
) -> Result<()> {
    // Fixtures
    let (source, mut repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);
    _ = repo.apply_config(&opts)?;

    let opts = BackupOptions::default();

    // first backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9")));
    let snapshot1 = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // second backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // third backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/3")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // remove first snapshot
    let repo = repo.drop_index();
    repo.delete_snapshots(&[snapshot1.id])?;

    // get prune plan
    let prune_opts = PruneOptions::default()
        .instant_delete(instant_delete)
        .max_unused(max_unused)
        .fast_repack(fast_repack);
    let plan = repo.prune_plan(&prune_opts)?;
    // TODO: Snapshot-test the plan (currently doesn't impl Serialize)
    // assert_ron_snapshot!("prune", plan);
    repo.prune(&prune_opts, plan)?;

    // run check
    let check_opts = CheckOptions::default().read_data(true);
    repo.check(check_opts)?.is_ok()?;

    if !instant_delete {
        // re-run if we only marked pack files. All marks should stay, as they are not old enough.
        let plan = repo.prune_plan(&prune_opts)?;
        repo.prune(&prune_opts, plan)?;
        repo.check(check_opts)?.is_ok()?;
        // re-run again with keep-delete = 0. Now all marked packs should be removed
        let prune_opts = prune_opts.keep_marked(Span::default());
        let plan = repo.prune_plan(&prune_opts)?;
        repo.prune(&prune_opts, plan)?;
        repo.check(check_opts)?.is_ok()?;
    }

    Ok(())
}

fn ids_of(be: &InMemoryBackend, tpe: FileType) -> Result<BTreeSet<Id>> {
    Ok(be.list(tpe)?.into_iter().collect())
}

#[rstest]
fn test_prune_marks_unindexed_packs_beside_a_single_small_index(
    tar_gz_testdata: Result<TestSource>,
) -> Result<()> {
    let source = tar_gz_testdata?;
    let be = Arc::new(InMemoryBackend::new());
    let backends = RepositoryBackends::new(be.clone(), None);
    let repo = Repository::new(&RepositoryOptions::default(), &backends)?
        .init(
            &Credentials::Masterkey(MasterKey::new()),
            &KeyOptions::default(),
            &ConfigOptions::default(),
        )?
        .to_indexed_ids()?;
    let opts = BackupOptions::default();

    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let packs_of_first_backup = ids_of(&be, FileType::Pack)?;
    let index_of_first_backup = ids_of(&be, FileType::Index)?;

    let repo = repo.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/3")));
    let second = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let repo = repo.drop_index();

    repo.delete_snapshots(&[second.id])?;
    for id in ids_of(&be, FileType::Index)?.difference(&index_of_first_backup) {
        be.remove(FileType::Index, id, false)?;
    }
    assert_ne!(ids_of(&be, FileType::Pack)?, packs_of_first_backup);

    let prune_opts = PruneOptions::default();
    let plan = repo.prune_plan(&prune_opts)?;
    repo.prune(&prune_opts, plan)?;

    let prune_opts = prune_opts.keep_marked(Span::default());
    let plan = repo.prune_plan(&prune_opts)?;
    repo.prune(&prune_opts, plan)?;

    assert_eq!(ids_of(&be, FileType::Pack)?, packs_of_first_backup);
    repo.check(CheckOptions::default().read_data(true))?
        .is_ok()?;
    Ok(())
}

#[rstest]
fn test_prune_parallel_to_backup(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
    #[values(
        LimitOption::Percentage(0),
        LimitOption::Percentage(50),
        LimitOption::Unlimited
    )]
    max_unused: LimitOption,
) -> Result<()> {
    // Fixtures
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);

    let opts = BackupOptions::default();
    let check_opts = CheckOptions::default().read_data(true);
    let prune_opts = PruneOptions::default().max_unused(max_unused);

    // first backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9")));
    let snapshot1 = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // second backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // remove first snapshot
    repo.delete_snapshots(&[snapshot1.id])?;

    // get prune plan
    let plan = repo.prune_plan(&prune_opts)?;

    // run third backup in "parallel" to the prune
    let repo = repo.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/3")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;
    let repo = repo.drop_index();

    // now execute the plan
    repo.prune(&prune_opts, plan)?;
    // Check fails as the needed blob is marked for deletion here. TODO: Make check respect marked packs and print only a warning
    // repo.check(check_opts)?.is_ok()?;

    // run prune again -> should keep the marks
    let plan = repo.prune_plan(&prune_opts)?;
    repo.prune(&prune_opts, plan)?;
    // Check fails as the needed blob is still marked
    // repo.check(check_opts)?.is_ok()?;

    // re-run again with keep-delete = 0. Now packs should be recovered.
    let prune_opts = prune_opts.keep_marked(Span::default());
    let plan = repo.prune_plan(&prune_opts)?;
    repo.prune(&prune_opts, plan)?;
    repo.check(check_opts)?.is_ok()?;
    Ok(())
}

#[rstest]
fn test_prune_parallel(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    // Fixtures
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);

    let opts = BackupOptions::default();
    let check_opts = CheckOptions::default().read_data(true);
    let prune_opts = PruneOptions::default();

    // first backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9")));
    let snapshot1 = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // re-read index
    let repo = repo.to_indexed_ids()?;
    // second backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // remove first snapshot
    repo.delete_snapshots(&[snapshot1.id])?;

    // get prune plan
    let plan = repo.prune_plan(&prune_opts)?;
    // get second prune plan
    let plan2 = repo.prune_plan(&prune_opts)?;

    // now execute the plan
    repo.prune(&prune_opts, plan)?;
    // execute second plan - note that this may error
    let _ = repo.prune(&prune_opts, plan2);
    // repo should be still ok
    repo.check(check_opts)?.is_ok()?;
    Ok(())
}

#[rstest]
fn test_prune_parallel_and_backup(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    // Fixtures
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);

    let opts = BackupOptions::default();
    let check_opts = CheckOptions::default().read_data(true);
    let prune_opts = PruneOptions::default().keep_marked(Span::default());

    // first backup
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let snapshot1 = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // remove snapshot
    repo.delete_snapshots(&[snapshot1.id])?;

    // get prune plan - will mark data to delete
    let plan = repo.prune_plan(&prune_opts)?;

    // second backup - will reuse the data in the repo
    let repo = repo.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let snapshot2 = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // now execute the first plan - data should be marked to delete
    repo.prune(&prune_opts, plan)?;

    // get a second prune plan - this should see the still-used data and recover the data
    let plan2 = repo.prune_plan(&prune_opts)?;

    // remove second snapshot
    repo.delete_snapshots(&[snapshot2.id])?;

    // get a third prune plan and directly execute it - this will remove the marked data
    let plan3 = repo.prune_plan(&prune_opts)?;
    repo.prune(&prune_opts, plan3)?;

    // execute second plan - note that this can fail
    let _ = repo.prune(&prune_opts, plan2);

    // third backup with same data
    let repo = repo.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/2")));
    let _ = repo.backup(&opts, &paths, SnapshotFile::default())?;

    // repair index to fix potential errors from index state due to parallel prunes
    repo.repair_index(&RepairIndexOptions::default(), false)?;

    // repo should be still ok
    dbg!(repo.check(check_opts))?.is_ok()?;
    Ok(())
}

/// Write `count` small files with unique content: each becomes its own data blob,
/// so the backup gives many blobs in few packs.
fn write_unique_files(dir: &std::path::Path, tag: &str, count: usize) -> Result<()> {
    fs::create_dir_all(dir)?;
    for i in 0..count {
        fs::write(dir.join(format!("{i:05}")), format!("{tag} {i}\n"))?;
    }
    Ok(())
}

#[test]
fn test_prune_does_not_rewrite_full_index_files() -> Result<()> {
    let be = Arc::new(InMemoryBackend::new());
    let backends = RepositoryBackends::new(be.clone(), None);
    let mut repo = Repository::new(&RepositoryOptions::default(), &backends)?.init(
        &Credentials::Masterkey(MasterKey::new()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?;
    let source = tempdir()?;
    let opts = BackupOptions::default();

    // two backups -> two index files, each with more than 10,000 blobs but far fewer than 10,000 packs
    for tag in ["a", "b"] {
        let dir = source.path().join(tag);
        write_unique_files(&dir, tag, 10_500)?;
        let indexed = repo.to_indexed_ids()?;
        let _ = indexed.backup(
            &opts,
            &PathList::from_iter(Some(dir)),
            SnapshotFile::default(),
        )?;
        repo = indexed.drop_index();
    }
    let before = ids_of(&be, FileType::Index)?;
    assert_eq!(before.len(), 2);

    // nothing to delete or repack: prune must not rewrite index files that are not small
    let prune_opts = PruneOptions::default();
    let plan = repo.prune_plan(&prune_opts)?;
    assert_eq!(plan.stats.index_files_rebuild, 0);
    repo.prune(&prune_opts, plan)?;
    assert_eq!(ids_of(&be, FileType::Index)?, before);

    // an unindexed pack beside them: prune still marks it (no index file to rewrite) and a later prune removes it
    let packs_before = ids_of(&be, FileType::Pack)?;
    let dir = source.path().join("x");
    write_unique_files(&dir, "x", 10)?;
    let indexed = repo.to_indexed_ids()?;
    let snap = indexed.backup(
        &opts,
        &PathList::from_iter(Some(dir)),
        SnapshotFile::default(),
    )?;
    repo = indexed.drop_index();
    repo.delete_snapshots(&[snap.id])?;
    for id in ids_of(&be, FileType::Index)?.difference(&before) {
        be.remove(FileType::Index, id, false)?;
    }
    assert_ne!(ids_of(&be, FileType::Pack)?, packs_before);
    let plan = repo.prune_plan(&prune_opts)?;
    repo.prune(&prune_opts, plan)?;
    let delete_now = PruneOptions::default().keep_marked(Span::default());
    let plan = repo.prune_plan(&delete_now)?;
    repo.prune(&delete_now, plan)?;
    assert_eq!(ids_of(&be, FileType::Pack)?, packs_before);
    assert_eq!(ids_of(&be, FileType::Index)?, before);

    // two small index files are still merged into one
    for tag in ["c", "d"] {
        let dir = source.path().join(tag);
        write_unique_files(&dir, tag, 10)?;
        let indexed = repo.to_indexed_ids()?;
        let _ = indexed.backup(
            &opts,
            &PathList::from_iter(Some(dir)),
            SnapshotFile::default(),
        )?;
        repo = indexed.drop_index();
    }
    assert_eq!(ids_of(&be, FileType::Index)?.len(), 4);
    let plan = repo.prune_plan(&prune_opts)?;
    assert_eq!(plan.stats.index_files_rebuild, 2);
    repo.prune(&prune_opts, plan)?;
    let after = ids_of(&be, FileType::Index)?;
    assert_eq!(after.len(), 3);
    assert!(before.is_subset(&after));

    repo.check(CheckOptions::default().read_data(true))?
        .is_ok()?;
    Ok(())
}

#[rstest]
fn test_restore_snapshot_reusing_blobs_of_packs_marked_in_parallel(
    tar_gz_testdata: Result<TestSource>,
    set_up_repo: Result<RepoOpen>,
) -> Result<()> {
    let (source, repo) = (tar_gz_testdata?, set_up_repo?.to_indexed_ids()?);
    let opts = BackupOptions::default();
    let prune_opts = PruneOptions::default().max_unused(LimitOption::Percentage(0));

    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9")));
    let snapshot1 = repo.backup(&opts, &paths, SnapshotFile::default())?;
    repo.delete_snapshots(&[snapshot1.id])?;
    let plan = repo.prune_plan(&prune_opts)?;

    let repo = repo.to_indexed_ids()?;
    let paths = PathList::from_iter(Some(source.0.path().join("0/0/9/3")));
    let opts_with_fixed_path = opts.as_path(PathBuf::from("file"));
    let _ = repo.backup(&opts_with_fixed_path, &paths, SnapshotFile::default())?;
    let repo = repo.drop_index();
    repo.prune(&prune_opts, plan)?;

    let repo = repo.to_indexed()?;
    let node = repo.node_from_snapshot_path("latest:3", |_| true)?;
    let ls = repo.ls(&node, &LsOptions::default())?;
    assert!(!node.is_dir());
    let restore_dir = tempdir()?;
    let restored = restore_dir.path().join("restored");
    let dest = LocalDestination::new(
        restored.to_str().expect("restore path is valid utf-8"),
        true,
        true,
    )?;
    let restore_opts = RestoreOptions::default();
    let plan = repo.prepare_restore(&restore_opts, ls.clone(), &dest, false)?;
    repo.restore(plan, &restore_opts, ls, &dest)?;

    assert_eq!(
        fs::read(restored)?,
        fs::read(source.0.path().join("0/0/9/3"))?
    );
    Ok(())
}

/// A backend that notes when it last took a pack, and refuses to take one more than allowed.
#[derive(Debug)]
struct PackWrites {
    inner: Arc<InMemoryBackend>,
    allowed: AtomicUsize,
    last: Mutex<Option<Timestamp>>,
}

impl ReadBackend for PackWrites {
    fn location(&self) -> String {
        self.inner.location()
    }
    fn list_with_size(&self, tpe: FileType) -> RusticResult<Vec<(Id, u32)>> {
        self.inner.list_with_size(tpe)
    }
    fn read_full(&self, tpe: FileType, id: &Id) -> RusticResult<Bytes> {
        self.inner.read_full(tpe, id)
    }
    fn read_partial(
        &self,
        tpe: FileType,
        id: &Id,
        cacheable: bool,
        offset: u32,
        length: u32,
    ) -> RusticResult<Bytes> {
        self.inner.read_partial(tpe, id, cacheable, offset, length)
    }
    fn warmup_path(&self, tpe: FileType, id: &Id) -> String {
        self.inner.warmup_path(tpe, id)
    }
}

impl WriteBackend for PackWrites {
    fn create(&self) -> RusticResult<()> {
        self.inner.create()
    }
    fn write_bytes(
        &self,
        tpe: FileType,
        id: &Id,
        cacheable: bool,
        content: BytesList,
    ) -> RusticResult<()> {
        if tpe == FileType::Pack {
            if self.allowed.load(Ordering::SeqCst) == 0 {
                return Err(RusticError::new(ErrorKind::Backend, "stopped"));
            }
            _ = self.allowed.fetch_sub(1, Ordering::SeqCst);
        }
        self.inner.write_bytes(tpe, id, cacheable, content)?;
        if tpe == FileType::Pack {
            *self.last.lock().unwrap() = Some(Timestamp::now());
        }
        Ok(())
    }
    fn remove(&self, tpe: FileType, id: &Id, cacheable: bool) -> RusticResult<()> {
        self.inner.remove(tpe, id, cacheable)
    }
}

/// The marks of a prune are dated after it has written its last new pack. One stopped while it
/// repacks has marked nothing, and leaves a repository that check finds sound.
#[test]
fn test_prune_marks_after_repacking() -> Result<()> {
    let be = Arc::new(PackWrites {
        inner: Arc::new(InMemoryBackend::new()),
        allowed: AtomicUsize::new(usize::MAX),
        last: Mutex::new(None),
    });
    // each blob in a pack of its own, so that a prune writes several
    let config = ConfigOptions::default()
        .set_treepack_size(ByteSize::b(1))
        .set_treepack_growfactor(0_u32)
        .set_datapack_size(ByteSize::b(1))
        .set_datapack_growfactor(0_u32);
    let repo = Repository::new(
        &RepositoryOptions::default().no_cache(true),
        &RepositoryBackends::new(be.clone(), None),
    )?
    .init(
        &Credentials::Masterkey(MasterKey::new()),
        &KeyOptions::default(),
        &config,
    )?
    .to_indexed_ids()?;
    let source = tempdir()?;
    write_unique_files(source.path(), "file", 10)?;
    let paths = PathList::from_iter(Some(source.path().to_path_buf()));
    let kept = repo.backup(&BackupOptions::default(), &paths, SnapshotFile::default())?;
    let repo = repo.to_indexed_ids()?;
    write_unique_files(source.path(), "changed file", 5)?;
    let gone = repo.backup(&BackupOptions::default(), &paths, SnapshotFile::default())?;
    repo.delete_snapshots(&[gone.id])?;
    let repo = repo.drop_index();

    let marks = || -> Result<Vec<_>> {
        let files: Vec<_> = repo
            .stream_files::<IndexFile>()?
            .collect::<RusticResult<_>>()?;
        Ok(files
            .into_iter()
            .flat_map(|(_, index)| index.packs_to_delete)
            .collect())
    };
    let check = || repo.check(CheckOptions::default().read_data(true))?.is_ok();
    // repacks what the kept snapshot uses, and marks the packs only the other one used
    let opts = PruneOptions::default()
        .repack_all(true)
        .max_repack(LimitOption::Unlimited);

    be.allowed.store(3, Ordering::SeqCst);
    assert!(repo.prune(&opts, repo.prune_plan(&opts)?).is_err());
    assert_eq!(marks()?.len(), 0);
    check()?;

    be.allowed.store(usize::MAX, Ordering::SeqCst);
    let plan = repo.prune_plan(&opts)?;
    assert!(plan.stats.packs.repack > 0);
    repo.prune(&opts, plan)?;
    let repacked = be.last.lock().unwrap().unwrap();
    let marks = marks()?;
    assert!(!marks.is_empty());
    assert!(marks.iter().all(|pack| pack.time >= Some(repacked)));
    check()?;
    assert_eq!(repo.get_all_snapshots()?.len(), 1);
    assert_eq!(repo.get_all_snapshots()?[0].id, kept.id);
    Ok(())
}
