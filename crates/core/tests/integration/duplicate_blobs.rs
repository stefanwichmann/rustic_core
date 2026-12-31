//! A blob two clients wrote at once is in two packs. Where the copy the index picks fails to
//! read, every read takes the other copy, as restic's `LoadBlob` tries every location of a
//! blob.

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use anyhow::Result;
use bytes::Bytes;
use rustic_backend::LocalBackend;
use rustic_core::{
    BackupOptions, BytesList, ConfigOptions, Credentials, ErrorKind, FileType, Id,
    IndexedFullStatus, KeyOptions, LocalDestination, LsOptions, OpenStatus, PathList, ReadBackend,
    Repository, RepositoryBackends, RepositoryOptions, RestoreOptions, RusticError, RusticResult,
    Severity, WriteBackend,
    repofile::{BlobType, IndexFile, IndexPack, MasterKey, SnapshotFile},
};
use tempfile::{TempDir, tempdir};

/// `len` bytes no compressor shrinks, the same for the same seed.
fn noise(mut seed: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed.to_le_bytes()[0]
        })
        .collect()
}

/// A repository in which two clients that loaded the index before either backed up wrote the
/// same folder, so each of its blobs is in two packs.
struct Duplicated {
    be: Arc<LocalBackend>,
    _repo: TempDir,
    backends: RepositoryBackends,
    key: MasterKey,
    snapshot: SnapshotFile,
    source: TempDir,
}

impl Duplicated {
    fn new() -> Result<Self> {
        let repo = tempdir()?;
        let be = Arc::new(LocalBackend::new(repo.path().to_string_lossy(), [])?);
        let backends = RepositoryBackends::new(be.clone(), None);
        let key = MasterKey::new();
        let _ = Repository::new(&RepositoryOptions::default().no_cache(true), &backends)?.init(
            &Credentials::Masterkey(key.clone()),
            &KeyOptions::default(),
            &ConfigOptions::default(),
        )?;
        let source = tempdir()?;
        fs::create_dir(source.path().join("sub"))?;
        fs::write(source.path().join("sub/file.bin"), noise(1, 65_536))?;
        let mut dup = Self {
            be,
            _repo: repo,
            backends,
            key,
            snapshot: SnapshotFile::default(),
            source,
        };
        let paths = PathList::from_iter(Some(dup.source.path().to_path_buf()));
        let (client_1, client_2) = (dup.open()?.to_indexed_ids()?, dup.open()?.to_indexed_ids()?);
        dup.snapshot =
            client_1.backup(&BackupOptions::default(), &paths, SnapshotFile::default())?;
        let _ = client_2.backup(&BackupOptions::default(), &paths, SnapshotFile::default())?;
        Ok(dup)
    }

    fn open(&self) -> Result<Repository<OpenStatus>> {
        self.open_over(&self.backends)
    }

    fn open_over(&self, backends: &RepositoryBackends) -> Result<Repository<OpenStatus>> {
        Ok(
            Repository::new(&RepositoryOptions::default().no_cache(true), backends)?
                .open(&Credentials::Masterkey(self.key.clone()))?,
        )
    }

    /// The repository through an application's own backend.
    fn watched(&self) -> Result<(Arc<Watching>, Repository<IndexedFullStatus>)> {
        let be = Arc::new(Watching {
            inner: self.be.clone(),
            refused: Mutex::default(),
            read: Mutex::default(),
            passed: Mutex::default(),
        });
        let repo = self.open_over(&RepositoryBackends::new(be.clone(), None))?;
        Ok((be, repo.to_indexed()?))
    }

    fn file(&self) -> PathBuf {
        self.source.path().join("sub/file.bin")
    }

    /// The packs holding blob `id` of type `tpe`, as the index files list them.
    fn packs_of(&self, tpe: BlobType, id: &Id) -> Result<BTreeSet<Id>> {
        let mut packs = BTreeSet::new();
        for file in self.open()?.stream_files::<IndexFile>()? {
            let packs_in: Vec<IndexPack> = file?.1.packs;
            packs.extend(
                packs_in
                    .iter()
                    .filter(|p| p.blob_type() == tpe && p.blobs.iter().any(|b| *b.id == *id))
                    .map(|p| *p.id),
            );
        }
        Ok(packs)
    }

    /// Flips every byte of a pack, keeping its size.
    fn damage(&self, pack: &Id) -> Result<()> {
        let bytes: Vec<u8> = self
            .be
            .read_full(FileType::Pack, pack)?
            .iter()
            .map(|b| !b)
            .collect();
        self.be.remove(FileType::Pack, pack, false)?;
        self.be
            .write_bytes(FileType::Pack, pack, false, bytes.into())?;
        Ok(())
    }

    /// The file's one data blob, the pack the index picks for it and the other pack holding it.
    fn data_copies(&self, repo: &Repository<IndexedFullStatus>) -> Result<(Id, Id, Id)> {
        let file = repo.node_from_path(self.snapshot.tree, &self.file())?;
        let blob = file.content.as_ref().unwrap()[0];
        let picked = *repo.get_index_entry(&blob)?.pack;
        let packs = self.packs_of(BlobType::Data, &blob)?;
        assert_eq!(packs.len(), 2, "both clients wrote the data blob");
        let other = *packs.iter().find(|p| **p != picked).unwrap();
        Ok((*blob, picked, other))
    }

    /// The pack a restore through `repo` reads the file's data blob from, and the other pack
    /// holding it. Each load of the index orders the two as it comes to them.
    fn restored_from(
        &self,
        be: &Watching,
        repo: &Repository<IndexedFullStatus>,
    ) -> Result<(Id, Id)> {
        let (_, one, two) = self.data_copies(repo)?;
        _ = self.restore(repo, tempdir()?.path())?;
        let read = be.read.lock().unwrap();
        assert_ne!(read.contains(&one), read.contains(&two));
        Ok(if read.contains(&one) {
            (one, two)
        } else {
            (two, one)
        })
    }

    fn restore(&self, repo: &Repository<IndexedFullStatus>, target: &Path) -> Result<Vec<u8>> {
        let node = repo.node_from_snapshot_path(&self.snapshot.id.to_string(), |_| true)?;
        let ls = repo.ls(&node, &LsOptions::default())?;
        let dest = LocalDestination::new(target.to_str().unwrap(), true, false)?;
        let opts = RestoreOptions::default();
        let plan = repo.prepare_restore(&opts, ls.clone(), &dest, false)?;
        repo.restore(plan, &opts, ls, &dest)?;
        Ok(fs::read(
            target
                .join(self.source.path().strip_prefix("/")?)
                .join("sub/file.bin"),
        )?)
    }
}

/// An application's own backend, which notes the packs read and the failed reads the engine got
/// past.
#[derive(Debug)]
struct Watching {
    inner: Arc<LocalBackend>,
    /// The pack whose reads it refuses, as after a cancel.
    refused: Mutex<Option<Id>>,
    read: Mutex<Vec<Id>>,
    passed: Mutex<Vec<Id>>,
}

impl ReadBackend for Watching {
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
        self.read.lock().unwrap().push(*id);
        if *self.refused.lock().unwrap() == Some(*id) {
            return Err(
                RusticError::new(ErrorKind::Backend, "cancelled").attach_severity(Severity::Fatal)
            );
        }
        self.inner.read_partial(tpe, id, cacheable, offset, length)
    }

    fn warmup_path(&self, tpe: FileType, id: &Id) -> String {
        self.inner.warmup_path(tpe, id)
    }

    fn passed_failed_read(&self, tpe: FileType, id: &Id) {
        assert_eq!(tpe, FileType::Pack);
        self.passed.lock().unwrap().push(*id);
    }
}

impl WriteBackend for Watching {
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

#[test]
fn a_backend_is_told_of_the_failed_read_a_restore_got_past() -> Result<()> {
    let dup = Duplicated::new()?;
    let (be, repo) = dup.watched()?;
    let (picked, _) = dup.restored_from(&be, &repo)?;
    dup.be.remove(FileType::Pack, &picked, false)?;

    let target = tempdir()?;
    assert_eq!(dup.restore(&repo, target.path())?, noise(1, 65_536));
    assert_eq!(*be.passed.lock().unwrap(), [picked]);
    Ok(())
}

#[test]
fn a_refused_read_of_another_copy_ends_the_restore_and_not_the_first_failure() -> Result<()> {
    let dup = Duplicated::new()?;
    let (be, repo) = dup.watched()?;
    let (picked, other) = dup.restored_from(&be, &repo)?;
    dup.be.remove(FileType::Pack, &picked, false)?;
    *be.refused.lock().unwrap() = Some(other);

    let target = tempdir()?;
    let err = dup.restore(&repo, target.path()).unwrap_err();
    assert!(err.downcast::<Box<RusticError>>()?.is_fatal());
    assert_eq!(*be.passed.lock().unwrap(), [picked]);
    Ok(())
}

#[test]
fn a_restore_no_copy_reads_for_got_past_no_failure() -> Result<()> {
    let dup = Duplicated::new()?;
    let (be, repo) = dup.watched()?;
    let (picked, other) = dup.restored_from(&be, &repo)?;
    dup.be.remove(FileType::Pack, &picked, false)?;
    dup.be.remove(FileType::Pack, &other, false)?;

    let target = tempdir()?;
    let err = dup.restore(&repo, target.path()).unwrap_err();
    let err = err.downcast::<Box<RusticError>>()?;
    assert!(!err.is_fatal());
    assert!(err.to_string().contains(&picked.to_hex().to_string()));
    assert!(be.passed.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn a_tree_read_tells_of_the_failure_it_got_past_and_hands_on_a_refusal() -> Result<()> {
    let dup = Duplicated::new()?;
    let (be, repo) = dup.watched()?;
    let root = *dup.snapshot.tree;
    let picked = *repo.get_index_entry(&dup.snapshot.tree)?.pack;
    let copies = dup.packs_of(BlobType::Tree, &root)?;
    let other = *copies.iter().find(|pack| **pack != picked).unwrap();
    dup.be.remove(FileType::Pack, &picked, false)?;

    let file = repo.node_from_path(dup.snapshot.tree, &dup.file())?;
    assert_eq!(file.meta.size, 65_536);
    let passed = std::mem::take(&mut *be.passed.lock().unwrap());
    assert!(!passed.is_empty() && passed.iter().all(|pack| *pack == picked));

    *be.refused.lock().unwrap() = Some(other);
    let err = repo
        .node_from_path(dup.snapshot.tree, &dup.file())
        .unwrap_err();
    assert!(err.is_fatal());
    assert_eq!(*be.passed.lock().unwrap(), [picked]);
    Ok(())
}

/// A damaged copy is no failure of the backend, so it is told of none: a call would stand for
/// another read of that pack, which may have failed for good.
#[test]
fn a_backend_is_told_of_no_failed_read_where_a_copy_is_damaged() -> Result<()> {
    let dup = Duplicated::new()?;
    let (be, repo) = dup.watched()?;
    let picked = *repo.get_index_entry(&dup.snapshot.tree)?.pack;
    dup.damage(&picked)?;

    let file = repo.node_from_path(dup.snapshot.tree, &dup.file())?;
    assert_eq!(file.meta.size, 65_536);
    assert!(be.passed.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn a_restore_reads_a_blob_from_its_intact_copy_when_the_picked_one_is_damaged() -> Result<()> {
    let dup = Duplicated::new()?;
    let repo = dup.open()?.to_indexed()?;
    let (_, picked, _) = dup.data_copies(&repo)?;
    dup.damage(&picked)?;

    let target = tempdir()?;
    assert_eq!(dup.restore(&repo, target.path())?, noise(1, 65_536));
    Ok(())
}

#[test]
fn a_restore_reads_a_blob_from_its_other_copy_when_the_picked_pack_is_missing() -> Result<()> {
    let dup = Duplicated::new()?;
    let repo = dup.open()?.to_indexed()?;
    let (_, picked, _) = dup.data_copies(&repo)?;
    dup.be.remove(FileType::Pack, &picked, false)?;

    let target = tempdir()?;
    assert_eq!(dup.restore(&repo, target.path())?, noise(1, 65_536));
    Ok(())
}

#[test]
fn a_blob_read_and_a_dump_read_the_intact_copy_when_the_picked_one_is_damaged() -> Result<()> {
    let dup = Duplicated::new()?;
    let repo = dup.open()?.to_indexed()?;
    let (blob, picked, _) = dup.data_copies(&repo)?;
    dup.damage(&picked)?;

    let read = repo.cat_blob(BlobType::Data, &blob.to_hex())?;
    assert_eq!(read.to_vec(), noise(1, 65_536));
    let file = repo.node_from_path(dup.snapshot.tree, &dup.file())?;
    let mut dumped = Vec::new();
    repo.dump(&file, &mut dumped)?;
    assert_eq!(dumped, noise(1, 65_536));
    Ok(())
}

#[test]
fn a_tree_reads_from_its_intact_copy_when_the_picked_one_is_damaged() -> Result<()> {
    let dup = Duplicated::new()?;
    let repo = dup.open()?.to_indexed()?;
    let root = *dup.snapshot.tree;
    let picked = *repo.get_index_entry(&dup.snapshot.tree)?.pack;
    assert_eq!(
        dup.packs_of(BlobType::Tree, &root)?.len(),
        2,
        "both clients wrote the tree"
    );
    dup.damage(&picked)?;

    let file = repo.node_from_path(dup.snapshot.tree, &dup.file())?;
    assert_eq!(file.meta.size, 65_536);
    Ok(())
}
