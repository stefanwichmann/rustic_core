//! A blob two clients wrote at once is in two packs. Where the copy the index picks fails to
//! read, every read takes the other copy, as restic's `LoadBlob` tries every location of a
//! blob.

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::Result;
use bytes::Bytes;
use rustic_backend::LocalBackend;
use rustic_core::{
    BackupOptions, BytesList, CheckOptions, ConfigOptions, Credentials, FileType, Id,
    IndexedFullStatus, KeyOptions, LocalDestination, LsOptions, OpenStatus, PathList, ReadBackend,
    Repository, RepositoryBackends, RepositoryOptions, RestoreOptions, RusticResult, WriteBackend,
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
        Ok(
            Repository::new(&RepositoryOptions::default().no_cache(true), &self.backends)?
                .open(&Credentials::Masterkey(self.key.clone()))?,
        )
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

/// A backend that answers a range reaching past the end of a file with the bytes it has, as an
/// HTTP server does.
#[derive(Debug)]
struct Clipping(Arc<LocalBackend>);

impl ReadBackend for Clipping {
    fn location(&self) -> String {
        self.0.location()
    }

    fn list_with_size(&self, tpe: FileType) -> RusticResult<Vec<(Id, u32)>> {
        self.0.list_with_size(tpe)
    }

    fn read_full(&self, tpe: FileType, id: &Id) -> RusticResult<Bytes> {
        self.0.read_full(tpe, id)
    }

    fn read_partial(
        &self,
        tpe: FileType,
        id: &Id,
        _cacheable: bool,
        offset: u32,
        length: u32,
    ) -> RusticResult<Bytes> {
        let file = self.0.read_full(tpe, id)?;
        let start = file.len().min(offset as usize);
        let end = file.len().min(offset as usize + length as usize);
        Ok(file.slice(start..end))
    }

    fn warmup_path(&self, tpe: FileType, id: &Id) -> String {
        self.0.warmup_path(tpe, id)
    }
}

impl WriteBackend for Clipping {
    fn create(&self) -> RusticResult<()> {
        self.0.create()
    }

    fn write_bytes(
        &self,
        tpe: FileType,
        id: &Id,
        cacheable: bool,
        content: BytesList,
    ) -> RusticResult<()> {
        self.0.write_bytes(tpe, id, cacheable, content)
    }

    fn remove(&self, tpe: FileType, id: &Id, cacheable: bool) -> RusticResult<()> {
        self.0.remove(tpe, id, cacheable)
    }
}

impl Duplicated {
    /// Serves the repository by a backend that clips ranges.
    fn clipping(mut self) -> Self {
        self.backends = RepositoryBackends::new(Arc::new(Clipping(self.be.clone())), None);
        self
    }

    /// Cuts a pack to half its bytes. The whole pack's bytes.
    fn halve(&self, pack: &Id) -> Result<Bytes> {
        let bytes = self.be.read_full(FileType::Pack, pack)?;
        self.replace(pack, bytes.slice(..bytes.len() / 2))?;
        Ok(bytes)
    }

    fn replace(&self, pack: &Id, bytes: Bytes) -> Result<()> {
        self.be.remove(FileType::Pack, pack, false)?;
        self.be
            .write_bytes(FileType::Pack, pack, false, bytes.into())?;
        Ok(())
    }
}

#[test]
fn a_restore_reads_the_intact_copy_when_a_server_answers_the_other_one_short() -> Result<()> {
    let dup = Duplicated::new()?.clipping();
    let repo = dup.open()?.to_indexed()?;
    let (_, picked, other) = dup.data_copies(&repo)?;

    // each in turn, as the restore's plan may pick another copy than the index gives first
    for pack in [picked, other] {
        let whole = dup.halve(&pack)?;
        let target = tempdir()?;
        assert_eq!(dup.restore(&repo, target.path())?, noise(1, 65_536));
        dup.replace(&pack, whole)?;
    }
    Ok(())
}

#[test]
fn a_check_reports_a_truncated_pack_a_server_answers_short() -> Result<()> {
    let dup = Duplicated::new()?.clipping();
    let (_, picked, _) = dup.data_copies(&dup.open()?.to_indexed()?)?;
    _ = dup.halve(&picked)?;

    let results = dup.open()?.check(CheckOptions::default().read_data(true))?;

    let reported = format!("{results:?}");
    assert!(
        reported.contains(&format!(
            "ErrorReadingPack {{ id: PackId({}",
            picked.to_hex().as_str()
        )),
        "the read of the truncated pack is not reported: {reported}"
    );
    Ok(())
}
