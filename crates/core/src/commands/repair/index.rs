//! `repair` index subcommand
use derive_setters::Setters;
use log::{debug, info, warn};

use std::collections::{BTreeSet, HashMap};

use crate::{
    backend::{
        FileType, ReadBackend, WriteBackend,
        decrypt::{DecryptReadBackend, DecryptWriteBackend},
    },
    error::{ErrorKind, RusticError, RusticResult},
    index::{GlobalIndex, binarysorted::IndexCollector, indexer::Indexer},
    repofile::{
        IndexFile, IndexId, IndexPack, PackHeader, PackHeaderRef, indexfile::IndexMarkType,
        packfile::PackId,
    },
    repository::{Open, Repository},
};

#[cfg_attr(feature = "clap", derive(clap::Parser))]
#[derive(Default, Debug, Clone, Copy, Setters)]
#[setters(into)]
#[non_exhaustive]
/// Options for the `repair index` command
pub struct RepairIndexOptions {
    /// Read all data packs, i.e. completely re-create the index
    #[cfg_attr(feature = "clap", clap(long))]
    pub read_all: bool,
}

/// Runs the `repair index` command
///
/// # Type Parameters
///
/// * `P` - The progress bar type
/// * `S` - The state the repository is in
///
/// # Arguments
///
/// * `repo` - The repository to repair
/// * `dry_run` - Whether to actually modify the repository or just print what would be done
pub(crate) fn repair_index<S: Open>(
    repo: &Repository<S>,
    opts: RepairIndexOptions,
    dry_run: bool,
) -> RusticResult<()> {
    if repo.config().append_only == Some(true) {
        return Err(RusticError::new(
            ErrorKind::AppendOnly,
            "Repairing the index is not allowed in append-only repositories. Please disable append-only mode first, if you know what you are doing. Aborting.",
        ));
    }

    let be = repo.dbe();
    let index_ids = list_index_files(repo)?;
    let mut checker = PackChecker::new(repo)?;

    // The index files replaced are removed only once everything that replaces
    // them is written, so a stop or a failed write leaves every pack indexed.
    let mut replaced = Vec::new();

    let p = repo.progress_counter("reading index...");
    for index in be.stream_list::<IndexFile>(index_ids, &p)? {
        let (index_id, index) = index?;
        let (new_index, changed) = checker.check_pack(index, opts.read_all);
        match (changed, dry_run) {
            (true, true) => info!("would have modified index file {index_id}"),
            (true, false) => {
                if !new_index.is_empty() {
                    _ = be.save_file(&new_index)?;
                }
                replaced.push(index_id);
            }
            (false, _) => {} // nothing to do
        }
    }
    p.finish();

    let pack_read_header = checker.into_pack_to_read();
    repo.warm_up_wait(pack_read_header.iter().map(|(id, _, _)| *id))?;

    let indexer = Indexer::new(be.clone()).into_shared();
    let p = repo.progress_counter("reading pack headers");

    p.set_length(pack_read_header.len());
    for (id, size_hint, packsize) in pack_read_header {
        debug!("reading pack {id}...");
        match PackHeader::from_file(be, id, size_hint, packsize) {
            Err(err) => {
                warn!(
                    "error reading pack {id} (-> removing from index): {}",
                    err.display_log()
                );
            }
            Ok(header) => {
                let pack = IndexPack {
                    blobs: header.into_blobs(),
                    id,
                    ..Default::default()
                };
                if !dry_run {
                    // write pack file to index - without the delete mark
                    indexer.write().unwrap().add(pack)?;
                }
            }
        }
        p.inc(1);
    }
    indexer.write().unwrap().finalize()?;
    p.finish();

    for index_id in &replaced {
        be.remove(FileType::Index, index_id, true)?;
    }

    Ok(())
}

/// Lists the index files, which must happen before the packs are listed.
///
/// A client writes a pack before the index file naming it. Listing the index
/// files first therefore guarantees that every pack a listed index file names
/// was written before the pack listing: a pack it names that the pack listing
/// lacks really is missing, and is not one a concurrent backup wrote between
/// the two listings. Index files written after this listing are left alone.
fn list_index_files<S: Open>(repo: &Repository<S>) -> RusticResult<Vec<IndexId>> {
    let p = repo.progress_spinner("listing index files...");
    let ids = repo
        .dbe()
        .list(FileType::Index)?
        .into_iter()
        .map(IndexId::from)
        .collect();
    p.finish();
    Ok(ids)
}

/// Checks the packs index files name against the packs of the repository.
///
/// A pack can be named in several states: a prune marks a pack no index names yet, such as a
/// running backup's, and the backup then writes the index file naming it. Which state holds is
/// decided by `prune`, so every state is kept here and only a repeated one is dropped. Keeping
/// just the first one read would lose the pack's blobs when that is the mark.
struct PackChecker {
    /// The packs of the repository and their sizes
    packs: HashMap<PackId, u32>,
    /// The packs an index file names
    indexed: BTreeSet<PackId>,
    /// The entries kept: the pack, its mark and whether the entry lists blobs. A mark set on an
    /// unindexed pack lists none, so it does not stand in for one that does.
    kept: BTreeSet<(PackId, IndexMarkType, bool)>,
    /// The packs whose header has to be read, with a hint of its size
    packs_to_read: HashMap<PackId, u32>,
}

impl PackChecker {
    fn new<S: Open>(repo: &Repository<S>) -> RusticResult<Self> {
        let be = repo.dbe();
        let p = repo.progress_spinner("listing packs...");
        let packs: HashMap<_, _> = be
            .list_with_size(FileType::Pack)?
            .into_iter()
            .map(|(id, size)| (PackId::from(id), size))
            .collect();
        p.finish();

        Ok(Self::from_packs(packs))
    }

    fn from_packs(packs: HashMap<PackId, u32>) -> Self {
        Self {
            packs,
            indexed: BTreeSet::new(),
            kept: BTreeSet::new(),
            packs_to_read: HashMap::new(),
        }
    }

    fn check_pack(&mut self, indexfile: IndexFile, read_all: bool) -> (IndexFile, bool) {
        let mut new_index = IndexFile::default();
        let mut changed = false;
        for p in indexfile.all_packs() {
            let index_size = p.pack_size();
            let id = p.id;
            let Some(&size) = self.packs.get(&id) else {
                debug!("removing non-existing pack {id} from index");
                changed = true;
                continue;
            };
            _ = self.indexed.insert(id);

            if index_size != size {
                info!(
                    "pack {id}: size computed by index: {index_size}, actual size: {size}, will re-read header"
                );
            }

            if index_size != size || read_all {
                // pack exists, but sizes do not match or we want to read all pack files
                let size_hint = PackHeaderRef::from_index_pack(&p).size();
                let hint = self.packs_to_read.entry(id).or_default();
                *hint = size_hint.max(*hint);
                changed = true;
            } else if self.kept.insert((id, p.mark, !p.blobs.is_empty())) {
                new_index.add(p);
            } else {
                debug!("removing repeated entry of pack {id} from index");
                changed = true;
            }
        }
        (new_index, changed)
    }

    fn into_pack_to_read(self) -> Vec<(PackId, Option<u32>, u32)> {
        let Self {
            packs,
            indexed,
            kept,
            packs_to_read,
        } = self;
        packs
            .into_iter()
            .filter_map(|(id, size)| {
                let hint = packs_to_read.get(&id).copied();
                let skip = if hint.is_some() {
                    // an entry that was kept already lists the blobs
                    kept.contains(&(id, IndexMarkType::None, true))
                } else {
                    // packs which are listed but not contained in the index are read, too
                    indexed.contains(&id)
                };
                (!skip).then_some((id, hint, size))
            })
            .collect()
    }
}

pub(crate) fn index_checked_from_collector<S: Open>(
    repo: &Repository<S>,
    mut collector: IndexCollector,
) -> RusticResult<GlobalIndex> {
    let index_ids = list_index_files(repo)?;
    let mut checker = PackChecker::new(repo)?;
    let be = repo.dbe();

    let p = repo.progress_counter("reading index...");
    for index in be.stream_list::<IndexFile>(index_ids, &p)? {
        collector.extend(checker.check_pack(index?.1, false).0.packs);
    }
    p.finish();

    let pack_read_header = checker.into_pack_to_read();
    repo.warm_up_wait(pack_read_header.iter().map(|(id, _, _)| *id))?;

    let p = repo.progress_counter("reading pack headers");

    p.set_length(pack_read_header.len());

    let index_packs: Vec<_> = pack_read_header
        .into_iter()
        .map(|(id, size_hint, packsize)| {
            debug!("reading pack {id}...");
            let pack = IndexPack {
                id,
                blobs: PackHeader::from_file(be, id, size_hint, packsize)?.into_blobs(),
                ..Default::default()
            };
            p.inc(1);
            Ok(pack)
        })
        .collect::<RusticResult<_>>()?;
    p.finish();

    collector.extend(index_packs);
    Ok(GlobalIndex::new_from_index(collector.into_index()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Id, blob::BlobType};

    /// The entry of a pack of one blob, or without `blobs` the one a prune writes for a pack no
    /// index names.
    fn entry(id: PackId, mark: IndexMarkType, blobs: bool) -> IndexPack {
        let mut pack = IndexPack {
            id,
            size: Some(1_000),
            mark,
            ..Default::default()
        };
        if blobs {
            pack.add(Id::random().into(), BlobType::Data, 0, 900, None);
        }
        pack
    }

    fn file(pack: &IndexPack) -> IndexFile {
        let mut file = IndexFile::default();
        file.add(pack.clone());
        file
    }

    /// Checks one index file per entry, in order, and returns which entries were kept and the
    /// packs whose header is to be read.
    fn check(size: u32, entries: &[IndexPack]) -> (Vec<bool>, Vec<PackId>) {
        let packs = entries.iter().map(|pack| (pack.id, size)).collect();
        let mut checker = PackChecker::from_packs(packs);
        let kept = entries
            .iter()
            .map(|pack| {
                let (index, changed) = checker.check_pack(file(pack), false);
                assert_eq!(changed, index.is_empty());
                !changed
            })
            .collect();
        let to_read = checker.into_pack_to_read();
        (kept, to_read.into_iter().map(|(id, _, _)| id).collect())
    }

    #[test]
    fn a_live_entry_is_kept_beside_a_mark_in_either_order() {
        let id = PackId::from(Id::random());
        let live = entry(id, IndexMarkType::None, true);
        for mark in [IndexMarkType::Delete, IndexMarkType::Recover] {
            for blobs in [false, true] {
                let marked = entry(id, mark, blobs);
                for entries in [[marked.clone(), live.clone()], [live.clone(), marked]] {
                    let (kept, to_read) = check(1_000, &entries);
                    assert_eq!(kept, [true, true], "{mark:?}, blobs {blobs}");
                    assert!(to_read.is_empty());
                }
            }
        }
    }

    #[test]
    fn a_mark_without_blobs_does_not_stand_in_for_one_with_blobs() {
        let id = PackId::from(Id::random());
        let entries = [false, true].map(|blobs| entry(id, IndexMarkType::Delete, blobs));
        assert_eq!(check(1_000, &entries).0, [true, true]);
    }

    #[test]
    fn a_repeated_entry_is_dropped() {
        let id = PackId::from(Id::random());
        for mark in [
            IndexMarkType::None,
            IndexMarkType::Delete,
            IndexMarkType::Recover,
        ] {
            let pack = entry(id, mark, true);
            let (kept, to_read) = check(1_000, &[pack.clone(), pack]);
            assert_eq!(kept, [true, false], "{mark:?}");
            assert!(to_read.is_empty());
        }
    }

    #[test]
    fn a_pack_of_another_size_is_read_once() {
        let id = PackId::from(Id::random());
        let entries =
            [IndexMarkType::Delete, IndexMarkType::None].map(|mark| entry(id, mark, true));
        assert_eq!(check(2_000, &entries), (vec![false, false], vec![id]));
    }
}
