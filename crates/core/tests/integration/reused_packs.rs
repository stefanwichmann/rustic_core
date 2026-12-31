//! A backup checks, before it saves its snapshot, that the packs it built on still exist
//! (rustic-swift #926).

use std::{
    collections::BTreeSet,
    error::Error as _,
    fs,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use anyhow::Result;
use bytes::Bytes;
use bytesize::ByteSize;
use jiff::Span;
use rstest::rstest;
use tempfile::{TempDir, tempdir};

use rustic_core::{
    BackupOptions, BytesList, CheckOptions, ConfigOptions, Credentials, ErrorKind, FileType, Id,
    KeyOptions, LimitOption, OpenStatus, ParentOptions, PathList, PruneOptions, ReadBackend,
    RepairIndexOptions, Repository, RepositoryBackends, RepositoryOptions, ReusedDataGone,
    RusticError, RusticResult, Severity, WriteBackend,
    repofile::{BlobType, IndexFile, MasterKey, SnapshotFile},
};
use rustic_testing::backend::in_memory_backend::InMemoryBackend;

type Hook = Box<dyn FnOnce() + Send>;

/// Storage that runs a second client's work at a point of the backup, counts the listings of the
/// packs, and can leave files out of one, as a listing that lags behind does.
struct Packs {
    inner: Arc<dyn WriteBackend>,
    /// Runs before the first pack is written, which every other write waits for.
    before_write: Mutex<Option<Hook>>,
    /// Runs before the packs are listed, all written by then.
    before_list: Mutex<Option<Hook>>,
    unlisted: Mutex<BTreeSet<Id>>,
    listings: AtomicUsize,
    /// Refuses the read of a part of a pack, as after a cancel.
    refuses: AtomicBool,
}

impl std::fmt::Debug for Packs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Packs")
    }
}

impl Packs {
    fn files(&self, tpe: FileType) -> BTreeSet<Id> {
        self.inner.list(tpe).unwrap().into_iter().collect()
    }

    fn packs(&self) -> BTreeSet<Id> {
        self.files(FileType::Pack)
    }

    fn run(hook: &Mutex<Option<Hook>>) {
        let mut hook = hook.lock().unwrap();
        if let Some(hook) = hook.take() {
            hook();
        }
    }
}

impl ReadBackend for Packs {
    fn location(&self) -> String {
        self.inner.location()
    }

    fn list_with_size(&self, tpe: FileType) -> RusticResult<Vec<(Id, u32)>> {
        if tpe == FileType::Pack {
            Self::run(&self.before_list);
            _ = self.listings.fetch_add(1, Ordering::SeqCst);
        }
        let unlisted = self.unlisted.lock().unwrap();
        let mut files = self.inner.list_with_size(tpe)?;
        files.retain(|(id, _)| !unlisted.contains(id));
        Ok(files)
    }

    fn read_full(&self, tpe: FileType, id: &Id) -> RusticResult<Bytes> {
        // the storage panics on a file it does not hold
        if tpe == FileType::Index && !self.files(tpe).contains(id) {
            return Err(RusticError::new(ErrorKind::Backend, "file not found"));
        }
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
        if self.refuses.load(Ordering::SeqCst) {
            let refusal = RusticError::new(ErrorKind::Backend, "cancelled");
            return Err(refusal.attach_severity(Severity::Fatal));
        }
        // the storage panics on a file it does not hold
        if tpe == FileType::Pack && !self.packs().contains(id) {
            return Err(RusticError::new(ErrorKind::Backend, "file not found"));
        }
        self.inner.read_partial(tpe, id, cacheable, offset, length)
    }

    fn warmup_path(&self, tpe: FileType, id: &Id) -> String {
        self.inner.warmup_path(tpe, id)
    }
}

impl WriteBackend for Packs {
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
            Self::run(&self.before_write);
        }
        self.inner.write_bytes(tpe, id, cacheable, content)
    }

    fn remove(&self, tpe: FileType, id: &Id, cacheable: bool) -> RusticResult<()> {
        self.inner.remove(tpe, id, cacheable)
    }
}

/// A repository of small packs and a source of files `a` and `b`, backed up once, and then the
/// folder `later` with a file, so that the next backup reuses packs and writes others.
struct Fixture {
    storage: Arc<Packs>,
    key: MasterKey,
    source: TempDir,
    first: SnapshotFile,
}

impl Fixture {
    fn new() -> Result<Self> {
        let storage = Arc::new(Packs {
            inner: Arc::new(InMemoryBackend::new()),
            before_write: Mutex::default(),
            before_list: Mutex::default(),
            unlisted: Mutex::default(),
            listings: AtomicUsize::default(),
            refuses: AtomicBool::default(),
        });
        let key = MasterKey::new();
        let config = ConfigOptions::default()
            .set_treepack_size(ByteSize::b(1))
            .set_treepack_growfactor(0_u32)
            .set_datapack_size(ByteSize::b(1))
            .set_datapack_growfactor(0_u32);
        _ = Repository::new(
            &RepositoryOptions::default().no_cache(true),
            &RepositoryBackends::new(storage.clone(), None),
        )?
        .init(
            &Credentials::Masterkey(key.clone()),
            &KeyOptions::default(),
            &config,
        )?;
        let source = tempdir()?;
        fs::write(source.path().join("a"), "content of a")?;
        fs::write(source.path().join("b"), "content of b")?;
        let first = backup(
            client(storage.clone(), &key),
            source.path(),
            &BackupOptions::default(),
        )?;
        fs::create_dir(source.path().join("later"))?;
        fs::write(source.path().join("later/c"), "content of c")?;
        storage.listings.store(0, Ordering::SeqCst);
        Ok(Self {
            storage,
            key,
            source,
            first,
        })
    }

    fn client(&self) -> Repository<OpenStatus> {
        client(self.storage.clone(), &self.key)
    }

    fn backup(&self, opts: &BackupOptions) -> RusticResult<SnapshotFile> {
        backup(self.client(), self.source.path(), opts)
    }

    /// What runs `work` as a second client's, which reaches the storage around the hooks.
    fn second_client(&self, work: impl FnOnce(&Repository<OpenStatus>) + Send + 'static) -> Hook {
        let (storage, key) = (self.storage.inner.clone(), self.key.clone());
        Box::new(move || work(&client(storage, &key)))
    }

    /// Runs `work` once the backup has loaded the index, before it writes a pack.
    fn as_it_begins(&self, work: impl FnOnce(&Repository<OpenStatus>) + Send + 'static) {
        *self.storage.before_write.lock().unwrap() = Some(self.second_client(work));
    }

    /// Runs `work` once the backup has written every pack.
    fn as_it_ends(&self, work: impl FnOnce(&Repository<OpenStatus>) + Send + 'static) {
        *self.storage.before_list.lock().unwrap() = Some(self.second_client(work));
    }

    fn snapshots(&self) -> Result<usize> {
        Ok(self.client().get_all_snapshots()?.len())
    }

    fn check(&self) -> Result<()> {
        self.client()
            .check(CheckOptions::default().read_data(true))?
            .is_ok()?;
        Ok(())
    }
}

fn client(storage: Arc<dyn WriteBackend>, key: &MasterKey) -> Repository<OpenStatus> {
    Repository::new(
        &RepositoryOptions::default().no_cache(true),
        &RepositoryBackends::new(storage, None),
    )
    .unwrap()
    .open(&Credentials::Masterkey(key.clone()))
    .unwrap()
}

fn backup(
    repo: Repository<OpenStatus>,
    source: &Path,
    opts: &BackupOptions,
) -> RusticResult<SnapshotFile> {
    let paths = PathList::from_iter(Some(source.to_path_buf()));
    repo.to_indexed_ids()?
        .backup(opts, &paths, SnapshotFile::default())
}

/// Deletes what no snapshot needs, as two prunes 23 hours apart do.
fn prune(repo: &Repository<OpenStatus>, repack_all: bool) {
    let opts = PruneOptions::default()
        .instant_delete(true)
        .repack_all(repack_all)
        .max_repack(LimitOption::Unlimited);
    repo.prune(&opts, repo.prune_plan(&opts).unwrap()).unwrap();
}

fn gone(result: RusticResult<SnapshotFile>) -> ReusedDataGone {
    let err = result.expect_err("the backup fails");
    *err.source()
        .and_then(|source| source.downcast_ref::<ReusedDataGone>())
        .unwrap_or_else(|| panic!("{err}"))
}

/// Another client forgets the parent and prunes while the backup runs, which has unchanged files.
/// It saves no snapshot, and the next backup stores the data again.
#[test]
fn a_backup_whose_reused_packs_were_pruned_saves_no_snapshot() -> Result<()> {
    let fixture = Fixture::new()?;
    let first = fixture.first.id;
    fixture.as_it_begins(move |repo| {
        repo.delete_snapshots(&[first]).unwrap();
        prune(repo, false);
    });
    assert!(!gone(fixture.backup(&BackupOptions::default())).still_indexed);
    assert_eq!(fixture.snapshots()?, 0);

    _ = fixture.backup(&BackupOptions::default())?;
    assert_eq!(fixture.snapshots()?, 1);
    fixture.check()
}

/// A prune deletes the packs of a backup that runs long, since no snapshot names them.
#[test]
fn a_backup_whose_own_packs_were_pruned_saves_no_snapshot() -> Result<()> {
    let fixture = Fixture::new()?;
    fixture.as_it_ends(|repo| prune(repo, false));
    assert!(!gone(fixture.backup(&BackupOptions::default())).still_indexed);
    assert_eq!(fixture.snapshots()?, 1);
    fixture.check()
}

/// A pack that went while the index still names it: a later backup would build on it again, until
/// an index repair takes it out.
#[test]
fn a_backup_that_needs_a_lost_pack_of_the_index_says_so() -> Result<()> {
    let fixture = Fixture::new()?;
    // the data of both unchanged files
    let lost: Vec<_> = {
        let repo = fixture.client();
        let index = repo.stream_files::<IndexFile>()?;
        let index: Vec<_> = index.collect::<RusticResult<_>>()?;
        let packs = index.into_iter().flat_map(|(_, index)| index.packs);
        packs
            .filter(|pack| pack.blobs.iter().all(|blob| blob.tpe == BlobType::Data))
            .map(|pack| *pack.id)
            .collect()
    };
    assert_eq!(lost.len(), 2);
    fixture
        .storage
        .inner
        .remove(FileType::Pack, &lost[0], false)?;
    for _ in 0..2 {
        assert!(gone(fixture.backup(&BackupOptions::default())).still_indexed);
        assert_eq!(fixture.snapshots()?, 1);
    }
    let repo = fixture.client();
    repo.repair_index(&RepairIndexOptions::default(), false)?;
    _ = fixture.backup(&BackupOptions::default())?;
    fixture.check()
}

/// Packs that hold only what this snapshot does not need may go meanwhile.
#[test]
fn a_prune_of_other_data_fails_no_backup() -> Result<()> {
    let fixture = Fixture::new()?;
    fs::write(fixture.source.path().join("b"), "changed content of b")?;
    _ = fixture.backup(&BackupOptions::default())?;
    let packs = fixture.storage.packs();
    fs::write(fixture.source.path().join("d"), "content of d")?;
    let first = fixture.first.id;
    fixture.as_it_begins(move |repo| {
        repo.delete_snapshots(&[first]).unwrap();
        prune(repo, false);
    });
    _ = fixture.backup(&BackupOptions::default())?;
    assert!(!packs.is_subset(&fixture.storage.packs()));
    fixture.check()
}

/// Data the snapshot needs may move to another pack meanwhile.
#[test]
fn a_prune_that_repacks_fails_no_backup() -> Result<()> {
    let fixture = Fixture::new()?;
    let packs = fixture.storage.packs();
    fixture.as_it_begins(|repo| prune(repo, true));
    _ = fixture.backup(&BackupOptions::default())?;
    assert!(packs.is_disjoint(&fixture.storage.packs()));
    assert_eq!(fixture.snapshots()?, 2);
    fixture.check()
}

/// A listing that lacks packs which are there decides nothing, but a refused read ends the backup.
#[test]
fn a_listing_that_lags_behind_fails_no_backup() -> Result<()> {
    for refuses in [false, true] {
        let fixture = Fixture::new()?;
        let storage = fixture.storage.clone();
        fixture.as_it_ends(move |_| {
            *storage.unlisted.lock().unwrap() = storage.packs();
            storage.refuses.store(refuses, Ordering::SeqCst);
        });
        let result = fixture.backup(&BackupOptions::default());
        fixture.storage.unlisted.lock().unwrap().clear();
        fixture.storage.refuses.store(false, Ordering::SeqCst);
        if refuses {
            assert!(result.unwrap_err().is_fatal());
            assert_eq!(fixture.snapshots()?, 1);
        } else {
            _ = result?;
            assert_eq!(fixture.snapshots()?, 2);
        }
        fixture.check()?;
    }
    Ok(())
}

/// Nor does a listing of the index that lacks the files the backup has just written, whether they
/// are there or another client's prune has put others in their place.
#[rstest]
fn an_index_listing_that_lags_behind_fails_no_backup(
    #[values(false, true)] replaced: bool,
) -> Result<()> {
    let fixture = Fixture::new()?;
    let storage = fixture.storage.clone();
    let (packs, index) = (storage.packs(), storage.files(FileType::Index));
    fixture.as_it_ends(move |repo| {
        let written = &storage.files(FileType::Index) - &index;
        if replaced {
            let keep = PruneOptions::default()
                .instant_delete(true)
                .keep_pack(Span::new().hours(1));
            repo.prune(&keep, repo.prune_plan(&keep).unwrap()).unwrap();
            assert!(written.is_disjoint(&storage.files(FileType::Index)));
        }
        let mut unlisted = storage.unlisted.lock().unwrap();
        // each pack the backup wrote, and one it reused
        unlisted.extend(&storage.packs() - &packs);
        unlisted.extend(packs.first());
        unlisted.extend(written);
    });
    let result = fixture.backup(&BackupOptions::default());
    fixture.storage.unlisted.lock().unwrap().clear();
    _ = result?;
    assert_eq!(fixture.snapshots()?, 2);
    fixture.check()
}

/// A pack the backup wrote may go too, where another client stored the same data meanwhile, but
/// not if that client's packs went as well, which only the index read again names.
#[rstest]
fn a_backup_whose_own_packs_are_gone_needs_their_twins(
    #[values(false, true)] twins_gone: bool,
) -> Result<()> {
    let fixture = Fixture::new()?;
    let twins = Arc::new(Mutex::new(BTreeSet::new()));
    let (storage, stored) = (fixture.storage.clone(), twins.clone());
    let (key, path) = (fixture.key.clone(), fixture.source.path().to_path_buf());
    fixture.as_it_begins(move |_| {
        let other = client(storage.inner.clone(), &key);
        _ = backup(other, &path, &BackupOptions::default()).unwrap();
        *stored.lock().unwrap() = storage.packs();
    });
    let storage = fixture.storage.clone();
    let first = fixture.storage.packs();
    fixture.as_it_ends(move |_| {
        let twins = twins.lock().unwrap();
        let own = &storage.packs() - &twins;
        assert!(!own.is_empty());
        for pack in &own {
            storage.inner.remove(FileType::Pack, pack, false).unwrap();
        }
        for pack in twins.difference(&first).filter(|_| twins_gone) {
            storage.inner.remove(FileType::Pack, pack, false).unwrap();
        }
    });
    let result = fixture.backup(&BackupOptions::default());
    if twins_gone {
        assert!(gone(result).still_indexed);
        assert_eq!(fixture.snapshots()?, 2);
        return Ok(());
    }
    _ = result?;
    assert_eq!(fixture.snapshots()?, 3);
    fixture
        .client()
        .repair_index(&RepairIndexOptions::default(), false)?;
    fixture.check()
}

/// Only an index file a listing names counts as one the next backup builds on. The backup's own is
/// read by its id too, but where a prune took it out with its packs, a cache can still hold it.
#[rstest]
fn an_index_file_no_listing_names_keeps_no_data_indexed(
    #[values(false, true)] is_listed: bool,
) -> Result<()> {
    let fixture = Fixture::new()?;
    let storage = fixture.storage.clone();
    let (packs, index) = (storage.packs(), storage.files(FileType::Index));
    fixture.as_it_ends(move |_| {
        for pack in &storage.packs() - &packs {
            storage.inner.remove(FileType::Pack, &pack, false).unwrap();
        }
        if !is_listed {
            let written = &storage.files(FileType::Index) - &index;
            storage.unlisted.lock().unwrap().extend(written);
        }
    });
    let gone = gone(fixture.backup(&BackupOptions::default()));
    assert_eq!(gone.still_indexed, is_listed);
    assert_eq!(fixture.snapshots()?, 1);
    Ok(())
}

/// The tree of an unchanged folder is data the snapshot needs, as its files' content is.
#[test]
fn a_backup_that_needs_a_lost_tree_of_a_folder_says_so() -> Result<()> {
    let fixture = Fixture::new()?;
    let second = fixture.backup(&BackupOptions::default())?;
    fs::write(fixture.source.path().join("d"), "content of d")?;
    let folder = fixture.source.path().join("later");
    let repo = fixture.client().to_indexed()?;
    let folder = repo.node_from_snapshot_and_path(&second, folder.to_str().unwrap())?;
    let tree = *folder.subtree.unwrap();
    let index = repo.stream_files::<IndexFile>()?;
    let index: Vec<_> = index.collect::<RusticResult<_>>()?;
    let mut packs = index.into_iter().flat_map(|(_, index)| index.packs);
    let lost = packs.find(|pack| pack.blobs.iter().any(|blob| *blob.id == tree));
    let lost = *lost.unwrap().id;
    let storage = fixture.storage.inner.clone();
    fixture.as_it_ends(move |_| storage.remove(FileType::Pack, &lost, false).unwrap());
    assert!(gone(fixture.backup(&BackupOptions::default())).still_indexed);
    assert_eq!(fixture.snapshots()?, 2);
    Ok(())
}

/// A repository that goes away lists no pack, which says nothing about its packs.
#[test]
fn a_repository_that_goes_away_has_not_lost_its_packs() -> Result<()> {
    let fixture = Fixture::new()?;
    let storage = fixture.storage.inner.clone();
    fixture.as_it_ends(move |_| {
        for tpe in [FileType::Config, FileType::Pack] {
            for id in storage.list(tpe).unwrap() {
                storage.remove(tpe, &id, false).unwrap();
            }
        }
    });
    let err = fixture.backup(&BackupOptions::default()).unwrap_err();
    assert!(err.source().is_none(), "{err}");
    Ok(())
}

/// The check costs one listing, and none where no snapshot is saved.
#[rstest]
#[case::saved(BackupOptions::default(), 1)]
#[case::dry_run(BackupOptions::default().dry_run(true), 0)]
fn the_packs_are_listed_once(#[case] opts: BackupOptions, #[case] listings: usize) -> Result<()> {
    let fixture = Fixture::new()?;
    _ = fixture.backup(&opts)?;
    assert_eq!(fixture.storage.listings.load(Ordering::SeqCst), listings);
    Ok(())
}

#[test]
fn a_skipped_backup_lists_no_packs() -> Result<()> {
    let fixture = Fixture::new()?;
    _ = fixture.backup(&BackupOptions::default())?;
    fixture.storage.listings.store(0, Ordering::SeqCst);
    let opts =
        BackupOptions::default().parent_opts(ParentOptions::default().skip_if_unchanged(true));
    _ = fixture.backup(&opts)?;
    assert_eq!(fixture.snapshots()?, 2);
    assert_eq!(fixture.storage.listings.load(Ordering::SeqCst), 0);
    Ok(())
}
