use std::{
    collections::BTreeSet,
    sync::{Arc, RwLock},
    time::{Duration, SystemTime},
};

use log::warn;

use crate::{
    backend::decrypt::DecryptWriteBackend,
    blob::{BlobId, BlobType, BlobTypeMap},
    error::RusticResult,
    repofile::{
        indexfile::{IndexFile, IndexId, IndexPack},
        packfile::PackId,
    },
};

pub(super) mod constants {
    use std::time::Duration;

    /// The maximum number of blobs to index before saving the index.
    pub(super) const MAX_COUNT: usize = 50_000;
    /// The maximum age of an index before saving the index.
    pub(super) const MAX_AGE: Duration = Duration::from_mins(5);
}

pub(crate) type SharedIndexer<BE> = Arc<RwLock<Indexer<BE>>>;

/// The `Indexer` is responsible for indexing blobs.
#[derive(Debug)]
pub struct Indexer<BE>
where
    BE: DecryptWriteBackend,
{
    /// The backend to write to.
    be: BE,
    /// The index file.
    file: IndexFile,
    /// The number of blobs indexed.
    count: usize,
    /// The time the indexer was created.
    created: SystemTime,
    /// The ids of the indexed blobs of each type: a data and a tree blob with
    /// one id are two blobs.
    indexed: Option<BlobTypeMap<BTreeSet<BlobId>>>,
    /// The packs added, if the blobs are kept too.
    packs: Vec<PackId>,
    /// The index files saved.
    saved: Vec<IndexId>,
}

impl<BE: DecryptWriteBackend> Indexer<BE> {
    /// Creates a new `Indexer`.
    ///
    /// # Type Parameters
    ///
    /// * `BE` - The backend type.
    ///
    /// # Arguments
    ///
    /// * `be` - The backend to write to.
    pub fn new(be: BE) -> Self {
        Self {
            be,
            file: IndexFile::default(),
            count: 0,
            created: SystemTime::now(),
            indexed: Some(BlobTypeMap::default()),
            packs: Vec::new(),
            saved: Vec::new(),
        }
    }

    /// Creates a new `Indexer` without an index.
    ///
    /// # Type Parameters
    ///
    /// * `BE` - The backend type.
    ///
    /// # Arguments
    ///
    /// * `be` - The backend to write to.
    pub fn new_unindexed(be: BE) -> Self {
        Self {
            be,
            file: IndexFile::default(),
            count: 0,
            created: SystemTime::now(),
            indexed: None,
            packs: Vec::new(),
            saved: Vec::new(),
        }
    }

    /// Resets the indexer.
    pub fn reset(&mut self) {
        self.file = IndexFile::default();
        self.count = 0;
        self.created = SystemTime::now();
    }

    /// Returns a `SharedIndexer` to use in multiple threads.
    ///
    /// # Type Parameters
    ///
    /// * `BE` - The backend type.
    pub fn into_shared(self) -> SharedIndexer<BE> {
        Arc::new(RwLock::new(self))
    }

    /// Finalizes the `Indexer`.
    ///
    /// # Errors
    ///
    /// * If the index file could not be serialized.
    pub fn finalize(&mut self) -> RusticResult<()> {
        self.save()
    }

    /// Save file if it contains packs.
    ///
    /// # Errors
    ///
    /// * If the index file could not be serialized.
    pub fn save(&mut self) -> RusticResult<()> {
        if !self.file.is_empty() {
            let id = self.be.save_file(&self.file)?;
            self.saved.push(IndexId::from(id));
        }
        Ok(())
    }

    /// Adds a pack to the `Indexer`.
    ///
    /// # Arguments
    ///
    /// * `pack` - The pack to add.
    ///
    /// # Errors
    ///
    /// * If the index file could not be serialized.
    pub fn add(&mut self, pack: IndexPack) -> RusticResult<()> {
        self.count += pack.blobs.len();

        if let Some(indexed) = &mut self.indexed {
            for blob in &pack.blobs {
                _ = indexed[blob.tpe].insert(blob.id);
            }
            self.packs.push(pack.id);
        }

        self.file.add(pack);

        // check if IndexFile needs to be saved
        let elapsed = self.created.elapsed().unwrap_or_else(|err| {
            warn!("couldn't get elapsed time from system time: {err:?}");
            Duration::ZERO
        });
        if self.count >= constants::MAX_COUNT || elapsed >= constants::MAX_AGE {
            self.save()?;
            self.reset();
        }
        Ok(())
    }

    /// Returns the packs added, or none for an indexer made with [`Indexer::new_unindexed`].
    pub fn packs(&self) -> &[PackId] {
        &self.packs
    }

    /// Returns the index files saved, which name all packs added once the indexer is finalized.
    pub fn saved(&self) -> &[IndexId] {
        &self.saved
    }

    /// Returns whether the blob of the given type and id is indexed.
    ///
    /// # Arguments
    ///
    /// * `tpe` - The blob type to check.
    /// * `id` - The id to check.
    pub fn has(&self, tpe: BlobType, id: &BlobId) -> bool {
        self.indexed
            .as_ref()
            .is_some_and(|indexed| indexed[tpe].contains(id))
    }
}
