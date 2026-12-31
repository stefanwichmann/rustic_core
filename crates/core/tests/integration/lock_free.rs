//! Reproductions of races between two clients of one lock-free repository.
//!
//! A `Hooked` backend runs a second client's work at a chosen point of the
//! first client's call: right after a listing returns, before the first
//! client reads what it listed.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use anyhow::Result;
use bytes::Bytes;
use tempfile::tempdir;

use rustic_core::{
    BackupOptions, BytesList, CheckOptions, ConfigOptions, Credentials, ErrorKind, FileType, Id,
    IndexedFullStatus, KeyOptions, LsOptions, OpenStatus, PathList, PruneOptions, ReadBackend,
    RepairIndexOptions, Repository, RepositoryBackends, RepositoryOptions, RusticError,
    RusticResult, Severity, WriteBackend,
    repofile::{MasterKey, SnapshotFile},
};
use rustic_testing::backend::in_memory_backend::InMemoryBackend;

type Hook = Box<dyn FnOnce() + Send>;

/// The hooked storage, the first client (through the hook), the second
/// client (around it) and their key.
type TwoClients = (
    Arc<Hooked>,
    Repository<OpenStatus>,
    Repository<OpenStatus>,
    MasterKey,
);

/// A backend that runs a hook once, right after a listing of one file type
/// returns, that can be gone
/// as a repository on an unmounted volume is, and that can fail every read.
pub(super) struct Hooked {
    pub(super) inner: Arc<dyn WriteBackend>,
    after_list: Mutex<Option<(FileType, Hook)>>,
    /// Runs before the packs are listed.
    before_pack_list: Mutex<Option<Hook>>,
    /// Runs before the first read of a part of a pack; every other such read waits for it.
    before_pack_read: Mutex<Option<Hook>>,
    /// Lists nothing and reads nothing, as a missing folder does.
    gone: AtomicBool,
    /// Refuses every request, as after a cancel.
    refused: AtomicBool,
    /// Refuses every request once a read failed.
    refuse_after_failure: AtomicBool,
    /// Fails every read of a file it still lists.
    dead: AtomicBool,
    /// The reads of whole files asked for.
    reads: AtomicUsize,
    /// The reads of whole files that failed.
    failed: Mutex<Vec<(FileType, Id)>>,
    /// The failed reads the engine said it got past.
    passed: Mutex<Vec<(FileType, Id)>>,
}

impl std::fmt::Debug for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked")
    }
}

impl Hooked {
    fn new(inner: Arc<dyn WriteBackend>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            after_list: Mutex::new(None),
            before_pack_list: Mutex::new(None),
            before_pack_read: Mutex::new(None),
            gone: AtomicBool::new(false),
            refused: AtomicBool::new(false),
            refuse_after_failure: AtomicBool::new(false),
            dead: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            failed: Mutex::new(Vec::new()),
            passed: Mutex::new(Vec::new()),
        })
    }

    fn refusal(&self) -> RusticResult<()> {
        if self.refused.load(Ordering::SeqCst) {
            return Err(
                RusticError::new(ErrorKind::Backend, "cancelled").attach_severity(Severity::Fatal)
            );
        }
        Ok(())
    }

    fn after_listing(&self, tpe: FileType, hook: impl FnOnce() + Send + 'static) {
        *self.after_list.lock().unwrap() = Some((tpe, Box::new(hook)));
    }
}

impl ReadBackend for Hooked {
    fn location(&self) -> String {
        self.inner.location()
    }

    fn list_with_size(&self, tpe: FileType) -> RusticResult<Vec<(Id, u32)>> {
        self.refusal()?;
        if tpe == FileType::Pack
            && let Some(hook) = self.before_pack_list.lock().unwrap().take()
        {
            hook();
        }
        if self.gone.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        let listing = self.inner.list_with_size(tpe)?;
        let hook = {
            let mut slot = self.after_list.lock().unwrap();
            match slot.take() {
                Some((t, hook)) if t == tpe => Some(hook),
                other => {
                    *slot = other;
                    None
                }
            }
        };
        if let Some(hook) = hook {
            hook();
        }
        Ok(listing)
    }

    fn read_full(&self, tpe: FileType, id: &Id) -> RusticResult<Bytes> {
        self.refusal()?;
        _ = self.reads.fetch_add(1, Ordering::SeqCst);
        if self.gone.load(Ordering::SeqCst) || self.dead.load(Ordering::SeqCst) {
            return Err(RusticError::new(ErrorKind::Backend, "read refused"));
        }
        self.inner.read_full(tpe, id).inspect_err(|_| {
            self.failed.lock().unwrap().push((tpe, *id));
            if self.refuse_after_failure.load(Ordering::SeqCst) {
                self.refused.store(true, Ordering::SeqCst);
            }
        })
    }

    fn passed_failed_read(&self, tpe: FileType, id: &Id) {
        self.passed.lock().unwrap().push((tpe, *id));
    }

    fn read_partial(
        &self,
        tpe: FileType,
        id: &Id,
        cacheable: bool,
        offset: u32,
        length: u32,
    ) -> RusticResult<Bytes> {
        if tpe == FileType::Pack
            && let Some(hook) = self.before_pack_read.lock().unwrap().take()
        {
            hook();
        }
        // the storage panics on a file it does not hold
        if !self.inner.list(tpe)?.contains(id) {
            return Err(RusticError::new(ErrorKind::Backend, "file not found"));
        }
        self.inner.read_partial(tpe, id, cacheable, offset, length)
    }

    fn warmup_path(&self, tpe: FileType, id: &Id) -> String {
        self.inner.warmup_path(tpe, id)
    }
}

impl WriteBackend for Hooked {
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
        self.inner.write_bytes(tpe, id, cacheable, content)
    }

    fn remove(&self, tpe: FileType, id: &Id, cacheable: bool) -> RusticResult<()> {
        self.inner.remove(tpe, id, cacheable)
    }
}

/// Opens a client on `be`, uncached, so every read goes to the backend.
fn client(be: Arc<dyn WriteBackend>, key: &MasterKey) -> Result<Repository<OpenStatus>> {
    let repo = Repository::new(
        &RepositoryOptions::default().no_cache(true),
        &RepositoryBackends::new(be, None),
    )?
    .open(&Credentials::Masterkey(key.clone()))?;
    Ok(repo)
}

/// A repository holding `backups` backups, the hooked first client and a
/// second client that reaches the same storage without the hook.
fn two_clients(backups: &[&str]) -> Result<TwoClients> {
    let storage: Arc<dyn WriteBackend> = Arc::new(InMemoryBackend::new());
    let key = MasterKey::new();
    let mut repo = Repository::new(
        &RepositoryOptions::default().no_cache(true),
        &RepositoryBackends::new(storage.clone(), None),
    )?
    .init(
        &Credentials::Masterkey(key.clone()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?;
    for content in backups {
        repo = backup(repo, content)?;
    }
    let hooked = Hooked::new(storage.clone());
    let first = client(hooked.clone(), &key)?;
    let second = client(storage, &key)?;
    Ok((hooked, first, second, key))
}

/// Backs up one file holding `content`.
fn backup(repo: Repository<OpenStatus>, content: &str) -> Result<Repository<OpenStatus>> {
    let source = tempdir()?;
    let path = source.path().join(content);
    std::fs::write(&path, content)?;
    let indexed = repo.to_indexed_ids()?;
    _ = indexed.backup(
        &BackupOptions::default(),
        &PathList::from_iter(Some(path)),
        SnapshotFile::default(),
    )?;
    Ok(indexed.drop_index())
}

/// Every file of every snapshot reads through the repository's index.
fn every_file_reads(repo: &Repository<IndexedFullStatus>) -> Result<()> {
    for snap in repo.get_all_snapshots()? {
        let read = || -> RusticResult<()> {
            let root = repo.node_from_snapshot_and_path(&snap, "")?;
            for item in repo.ls(&root, &LsOptions::default())? {
                let (_, node) = item?;
                if node.is_file() {
                    let file = repo.open_file(&node)?;
                    _ = repo.read_file_at(&file, 0, 1)?;
                }
            }
            Ok(())
        };
        if let Err(err) = read() {
            panic!(
                "snapshot {} does not read through the index: {}",
                snap.id,
                err.display_log()
            );
        }
    }
    Ok(())
}

/// A backup that writes its index after prune reads the index, and its
/// snapshot before prune would list the snapshots, does not fail the prune,
/// and the prune and the next one keep its data.
#[test]
fn prune_plan_accepts_a_backup_written_during_its_index_read() -> Result<()> {
    let (hooked, first, second, key) = two_clients(&["a"])?;
    let storage = hooked.inner.clone();

    // The second client's backup runs right after prune lists the index files.
    hooked.after_listing(FileType::Index, move || {
        _ = backup(second, "b").expect("the second client's backup");
    });
    let opts = PruneOptions::default();
    let plan = first.prune_plan(&opts);

    let plan = match plan {
        Ok(plan) => plan,
        Err(err) => panic!(
            "prune plan fails on a sound repository: {}",
            err.display_log()
        ),
    };
    first.prune(&opts, plan)?;
    every_file_reads(&client(storage.clone(), &key)?.to_indexed()?)?;

    let repo = client(storage.clone(), &key)?;
    let opts = opts.keep_marked(jiff::Span::new());
    let plan = repo.prune_plan(&opts)?;
    repo.prune(&opts, plan)?;
    every_file_reads(&client(storage, &key)?.to_indexed()?)
}

/// A backup that writes a pack after repair index lists the packs, and
/// its index file before repair lists the index files, keeps its pack indexed.
#[test]
fn repair_index_keeps_a_pack_written_between_its_listings() -> Result<()> {
    let (hooked, first, second, key) = two_clients(&["a"])?;
    let storage = hooked.inner.clone();

    // The second client's backup runs right after repair lists the packs.
    hooked.after_listing(FileType::Pack, move || {
        _ = backup(second, "b").expect("the second client's backup");
    });
    first.repair_index(&RepairIndexOptions::default(), false)?;

    let packs = storage.list(FileType::Pack)?.len();
    assert_eq!(packs, 4, "both backups' data and tree packs exist");
    let after = client(storage, &key)?.to_indexed()?;
    every_file_reads(&after)
}

/// The ids of `reads`, all of index files.
fn sorted_index_files(reads: &Mutex<Vec<(FileType, Id)>>) -> Vec<Id> {
    let reads = reads.lock().unwrap();
    assert!(reads.iter().all(|(tpe, _)| *tpe == FileType::Index));
    let mut ids: Vec<_> = reads.iter().map(|(_, id)| *id).collect();
    ids.sort_unstable();
    ids
}

/// Right after the first client lists the index files, the second rewrites
/// the index as prune does: new index files first, then the old ones removed.
fn rewrite_index_after_listing(hooked: &Hooked, second: Repository<OpenStatus>) {
    hooked.after_listing(FileType::Index, move || {
        second
            .repair_index(&RepairIndexOptions::default().read_all(true), false)
            .expect("the second client's index rewrite");
    });
}

/// A listing that is refused after an index file was gone ends the load with
/// the refusal, not with the file's failed read, and the backend is told of
/// that read.
#[test]
fn an_index_load_hands_on_the_refusal_of_the_listing_after_a_replaced_file() -> Result<()> {
    // One index file, so no other read fails beside it.
    let (hooked, first, second, _) = two_clients(&["a"])?;
    rewrite_index_after_listing(&hooked, second);
    hooked.refuse_after_failure.store(true, Ordering::SeqCst);

    let Err(err) = first.to_indexed() else {
        panic!("the index load is refused");
    };
    assert!(err.is_fatal(), "{}", err.display_log());
    let failed = sorted_index_files(&hooked.failed);
    assert_eq!(failed.len(), 1);
    assert_eq!(sorted_index_files(&hooked.passed), failed);
    Ok(())
}

/// An index file another client replaces between this client's listing and
/// its read does not fail the index load, and the load sees every pack.
#[test]
fn index_load_survives_an_index_file_replaced_after_the_listing() -> Result<()> {
    let (hooked, first, second, _) = two_clients(&["a", "b"])?;
    rewrite_index_after_listing(&hooked, second);

    let indexed = match first.to_indexed() {
        Ok(indexed) => indexed,
        Err(err) => panic!("the index load fails: {}", err.display_log()),
    };
    // The backend was told of each failed read the load got past.
    let failed = sorted_index_files(&hooked.failed);
    let passed = sorted_index_files(&hooked.passed);
    assert!(!failed.is_empty());
    assert_eq!(passed, failed);
    // Every file reads through the loaded index.
    every_file_reads(&indexed)
}

/// Check's index read survives an index file replaced after its listing, and
/// finds no damage.
#[test]
fn check_survives_an_index_file_replaced_after_the_listing() -> Result<()> {
    let (hooked, first, second, _) = two_clients(&["a", "b"])?;
    rewrite_index_after_listing(&hooked, second);

    let results = match first.check(CheckOptions::default().read_data(true)) {
        Ok(results) => results,
        Err(err) => panic!("check fails: {}", err.display_log()),
    };
    assert!(results.is_ok().is_ok(), "{results:?}");
    Ok(())
}

/// Marks the packs only the first backup uses for deletion, and returns a hook that deletes them
/// as a prune past the deletion window does.
fn delete_marked_packs(second: Repository<OpenStatus>) -> Result<Hook> {
    let snapshots = second.get_all_snapshots()?;
    second.delete_snapshots(&[snapshots[0].id])?;
    let opts = PruneOptions::default();
    second.prune(&opts, second.prune_plan(&opts)?)?;
    Ok(Box::new(move || {
        let opts = PruneOptions::default().keep_marked(jiff::Span::new());
        let plan = second.prune_plan(&opts).expect("the second client's plan");
        second
            .prune(&opts, plan)
            .expect("the second client's prune");
    }))
}

/// Packs another client's prune deletes after check read the index are no damage, whether they are
/// gone when check lists the packs or only when it reads them.
#[test]
fn check_passes_beside_a_prune_that_deletes_marked_packs() -> Result<()> {
    for while_reading in [false, true] {
        let (hooked, first, second, _) = two_clients(&["a", "b"])?;
        let packs = hooked.inner.list(FileType::Pack)?.len();
        let hook = delete_marked_packs(second)?;
        assert_eq!(hooked.inner.list(FileType::Pack)?.len(), packs);
        let slot = if while_reading {
            &hooked.before_pack_read
        } else {
            &hooked.before_pack_list
        };
        *slot.lock().unwrap() = Some(hook);

        let results = first.check(CheckOptions::default().read_data(true))?;

        assert!(hooked.inner.list(FileType::Pack)?.len() < packs);
        assert!(
            results.0.is_empty(),
            "while reading {while_reading}: {results:?}"
        );
    }
    Ok(())
}

/// A pack that vanishes while the index still names it is missing, and so is every pack of a
/// repository that is no longer there.
#[test]
fn check_reports_packs_that_vanish_without_a_prune() -> Result<()> {
    for (gone, while_reading) in [(false, false), (false, true), (true, false)] {
        let (hooked, first, _, _) = two_clients(&["a"])?;
        let storage = hooked.inner.clone();
        let hook: Hook = if gone {
            let hooked = hooked.clone();
            Box::new(move || hooked.gone.store(true, Ordering::SeqCst))
        } else {
            Box::new(move || {
                for id in storage.list(FileType::Pack).expect("list the packs") {
                    storage
                        .remove(FileType::Pack, &id, false)
                        .expect("remove a pack");
                }
            })
        };
        let slot = if while_reading {
            &hooked.before_pack_read
        } else {
            &hooked.before_pack_list
        };
        *slot.lock().unwrap() = Some(hook);

        let results = first.check(CheckOptions::default().read_data(true))?;

        assert!(
            results.is_ok().is_err(),
            "gone {gone}, while reading {while_reading}: {results:?}"
        );
        let expected = if while_reading {
            "ErrorReadingPack"
        } else {
            "NoPack"
        };
        assert!(format!("{results:?}").contains(expected), "{results:?}");
    }
    Ok(())
}

/// An index file another client replaces while check compares the cache with the repository is no
/// damage.
#[test]
fn check_of_the_cache_survives_an_index_file_replaced_after_the_listing() -> Result<()> {
    let (hooked, _, second, key) = two_clients(&["a", "b"])?;
    let cache = tempdir()?;
    let first = Repository::new(
        &RepositoryOptions::default().cache_dir(cache.path().to_path_buf()),
        &RepositoryBackends::new(hooked.clone(), None),
    )?
    .open(&Credentials::Masterkey(key))?
    .to_indexed()?
    .drop_index();
    rewrite_index_after_listing(&hooked, second);

    let results = first.check(CheckOptions::default())?;

    assert!(hooked.after_list.lock().unwrap().is_none());
    assert!(results.0.is_empty(), "{results:?}");
    Ok(())
}

/// Prune's index read survives an index file replaced after its listing.
#[test]
fn prune_plan_survives_an_index_file_replaced_after_the_listing() -> Result<()> {
    let (hooked, first, second, key) = two_clients(&["a", "b"])?;
    let storage = hooked.inner.clone();
    rewrite_index_after_listing(&hooked, second);

    let opts = PruneOptions::default();
    let plan = match first.prune_plan(&opts) {
        Ok(plan) => plan,
        Err(err) => panic!("prune plan fails: {}", err.display_log()),
    };
    first.prune(&opts, plan)?;
    every_file_reads(&client(storage, &key)?.to_indexed()?)
}

/// A snapshot another client forgets between this client's listing and its
/// read does not fail loading all snapshots.
#[test]
fn snapshot_load_survives_a_snapshot_forgotten_after_the_listing() -> Result<()> {
    let (hooked, first, second, _) = two_clients(&["a", "b"])?;
    let storage = hooked.inner.clone();

    // The second client forgets one snapshot right after the first lists them.
    hooked.after_listing(FileType::Snapshot, move || {
        let snaps = second
            .get_all_snapshots()
            .expect("the second client's list");
        second
            .delete_snapshots(&[snaps[0].id])
            .expect("the second client's forget");
    });
    let snaps = match first.get_all_snapshots() {
        Ok(snaps) => snaps,
        Err(err) => panic!("loading the snapshots fails: {}", err.display_log()),
    };
    assert_eq!(snaps.len(), 1, "the remaining snapshot is loaded");
    assert_eq!(storage.list(FileType::Snapshot)?.len(), 1);
    Ok(())
}

/// Prune's snapshot read survives a snapshot forgotten after its listing.
#[test]
fn prune_plan_survives_a_snapshot_forgotten_after_the_listing() -> Result<()> {
    let (hooked, first, second, key) = two_clients(&["a", "b"])?;
    let storage = hooked.inner.clone();

    hooked.after_listing(FileType::Snapshot, move || {
        let snaps = second
            .get_all_snapshots()
            .expect("the second client's list");
        second
            .delete_snapshots(&[snaps[0].id])
            .expect("the second client's forget");
    });
    let opts = PruneOptions::default();
    let plan = match first.prune_plan(&opts) {
        Ok(plan) => plan,
        Err(err) => panic!("prune plan fails: {}", err.display_log()),
    };
    first.prune(&opts, plan)?;
    every_file_reads(&client(storage, &key)?.to_indexed()?)
}

/// An index file that fails to read and is still listed fails the load, as
/// before: only a file gone from the listing counts as replaced.
#[test]
fn index_load_fails_on_a_listed_index_file_that_does_not_read() -> Result<()> {
    let (hooked, first, _, _) = two_clients(&["a"])?;
    let storage = hooked.inner.clone();
    let index = storage.list(FileType::Index)?[0];
    storage.remove(FileType::Index, &index, false)?;
    storage.write_bytes(
        FileType::Index,
        &index,
        false,
        Bytes::from("damaged").into(),
    )?;

    assert!(
        first.to_indexed().is_err(),
        "the damaged index file is skipped"
    );
    Ok(())
}

/// Right after the first client lists the snapshots, the second rewrites one as a change of its
/// tags does: the new file first, then the old one removed.
fn rewrite_a_snapshot_after_listing(hooked: &Hooked, second: Repository<OpenStatus>) {
    hooked.after_listing(FileType::Snapshot, move || {
        let mut snap = second
            .get_all_snapshots()
            .expect("the second client's list")
            .remove(0);
        let old = snap.id;
        snap.label = "rewritten".to_string();
        second
            .save_snapshots(vec![snap])
            .and_then(|()| second.delete_snapshots(&[old]))
            .expect("the second client's rewrite");
    });
}

/// A snapshot another client rewrites between this client's listing and its read is loaded as
/// rewritten, not left out.
#[test]
fn snapshot_load_finds_a_snapshot_rewritten_after_the_listing() -> Result<()> {
    let (hooked, first, second, _) = two_clients(&["a", "b"])?;
    rewrite_a_snapshot_after_listing(&hooked, second);

    let snaps = first.get_all_snapshots()?;

    assert_eq!(snaps.len(), 2, "both snapshots are loaded");
    assert_eq!(
        snaps.iter().filter(|s| s.label == "rewritten").count(),
        1,
        "the rewritten snapshot is loaded as rewritten"
    );
    Ok(())
}

/// Prune keeps the data of a snapshot another client rewrites after prune's listing.
#[test]
fn prune_plan_keeps_a_snapshot_rewritten_after_the_listing() -> Result<()> {
    let (hooked, first, second, key) = two_clients(&["a", "b"])?;
    let storage = hooked.inner.clone();
    rewrite_a_snapshot_after_listing(&hooked, second);

    let opts = PruneOptions::default().instant_delete(true);
    let plan = first.prune_plan(&opts)?;
    first.prune(&opts, plan)?;

    let after = client(storage, &key)?;
    assert_eq!(after.get_all_snapshots()?.len(), 2);
    every_file_reads(&after.to_indexed()?)
}

/// A repository that disappears after the listing lists as empty: the load fails rather than
/// taking every file for removed.
#[test]
fn a_load_fails_when_the_repository_disappears_after_the_listing() -> Result<()> {
    for tpe in [FileType::Snapshot, FileType::Index] {
        let (hooked, first, _, _) = two_clients(&["a", "b"])?;
        let gone = hooked.clone();
        hooked.after_listing(tpe, move || gone.gone.store(true, Ordering::SeqCst));

        let failed = match tpe {
            FileType::Snapshot => first.get_all_snapshots().is_err(),
            _ => first.to_indexed().is_err(),
        };

        assert!(failed, "the {tpe} files of a missing repository load");
    }
    Ok(())
}

/// A backend that fails every read is not asked for every listed file.
#[test]
fn a_load_from_a_dead_backend_stops_at_its_first_failure() -> Result<()> {
    const SNAPSHOTS: usize = 500;
    let (hooked, first, second, _) = two_clients(&["a"])?;
    let snap = second.get_all_snapshots()?.remove(0);
    second.save_snapshots(
        (1..SNAPSHOTS)
            .map(|n| {
                let mut snap = snap.clone();
                snap.label = n.to_string();
                snap
            })
            .collect(),
    )?;
    hooked.dead.store(true, Ordering::SeqCst);
    hooked.reads.store(0, Ordering::SeqCst);

    assert!(first.get_all_snapshots().is_err());

    // each reading thread may have started one read more
    let reads = hooked.reads.load(Ordering::SeqCst);
    assert!(reads < SNAPSHOTS / 2, "{reads} of {SNAPSHOTS} files read");
    Ok(())
}
