//! `repair` index subcommand
use derive_setters::Setters;
use jiff::Timestamp;
use log::{debug, info, warn};

use std::collections::{BTreeMap, HashMap, hash_map::Entry};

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
        let (new_index, changed) = checker.check_index(index, opts.read_all);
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
    // A pack no index names is written live: restic reads no mark, and its blobs may be used.
    checker.finalize(IndexMarkType::None);
    p.finish();

    repo.warm_up_wait(checker.packs_to_read())?;

    let indexer = Indexer::new(be.clone()).into_shared();
    let p = repo.progress_counter("reading pack headers");
    p.set_length(checker.len());
    for (id, info) in checker.packs {
        debug!("reading pack {id}...");
        match PackHeader::from_file(be, id, info.size_hint, info.size) {
            Err(err) => {
                warn!(
                    "error reading pack {id} (-> removing from index): {}",
                    err.display_log()
                );
            }
            Ok(header) => {
                let blobs = header.into_blobs();
                for (mark, time) in info.to_read {
                    let pack = IndexPack {
                        blobs: blobs.clone(),
                        id,
                        time,
                        mark,
                        ..Default::default()
                    };
                    if !dry_run {
                        // write the rebuilt pack entry with its original mark and time
                        indexer.write().unwrap().add(pack)?;
                    }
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

#[derive(Default)]
struct PackCheckerInfo {
    /// The actual size of the pack
    size: u32,
    /// A hint of the size of the pack's header
    size_hint: Option<u32>,
    /// The entries kept as they are
    kept: KeptEntries,
    /// The marks of the entries to rebuild from the pack's header, and their earliest times
    to_read: BTreeMap<IndexMarkType, Option<Timestamp>>,
}

/// The entries of one pack kept as they are: the mark, whether blobs are listed, and the time.
///
/// Of entries of one mark `prune` goes by the earliest, where one without a time comes first. A
/// marked entry is dropped only for one no later, so dropping it changes neither when `prune` acts
/// on the mark nor whether the entry it goes by lists the blobs.
#[derive(Default)]
struct KeptEntries(Vec<(IndexMarkType, bool, Option<Timestamp>)>);

impl KeptEntries {
    /// Whether a kept entry makes another one of `mark` redundant. An entry without blobs, which
    /// `prune` writes for a pack no index names, never stands in for one that lists them.
    fn stand_in_for(&self, mark: IndexMarkType, blobs: bool, time: Option<Timestamp>) -> bool {
        self.0.iter().any(|(kept_mark, kept_blobs, kept_time)| {
            *kept_mark == mark
                && (*kept_blobs || !blobs)
                && (*kept_time <= time || !mark.has_mark())
        })
    }

    fn has_mark(&self, mark: IndexMarkType) -> bool {
        self.0.iter().any(|(kept_mark, ..)| *kept_mark == mark)
    }
}

struct PackChecker {
    packs: HashMap<PackId, PackCheckerInfo>,
}

impl PackChecker {
    fn new<S: Open>(repo: &Repository<S>) -> RusticResult<Self> {
        let be = repo.dbe();
        let p = repo.progress_spinner("listing packs...");
        let checker = Self::from_iter(be.list_with_size(FileType::Pack)?);
        p.finish();
        Ok(checker)
    }

    fn from_iter<I, ID>(iter: I) -> Self
    where
        I: IntoIterator<Item = (ID, u32)>,
        ID: Into<PackId>,
    {
        Self {
            packs: iter
                .into_iter()
                .map(|(id, size)| {
                    (
                        id.into(),
                        PackCheckerInfo {
                            size,
                            ..Default::default()
                        },
                    )
                })
                .collect(),
        }
    }

    fn check_index(&mut self, indexfile: IndexFile, read_all: bool) -> (IndexFile, bool) {
        let mut new_index = IndexFile::default();
        let mut changed = false;
        for p in indexfile.all_packs() {
            let index_size = p.pack_size();
            let id = p.id;
            match self.packs.entry(id) {
                Entry::Vacant(_) => {
                    // this pack does not exist => remove from index!
                    debug!("removing non-existing pack {id} from index");
                    changed = true;
                }
                Entry::Occupied(mut entry) => {
                    let info = entry.get_mut();
                    let size = info.size;

                    // pack exists; check size or read_all flag
                    if index_size != size {
                        info!(
                            "pack {id}: size computed by index: {index_size}, actual size: {size}, will re-read header"
                        );
                    }

                    if index_size != size || read_all {
                        // pack exists, but sizes do not match or we want to read all pack files
                        let size_hint = PackHeaderRef::from_index_pack(&p).size();
                        info.size_hint = info.size_hint.max(Some(size_hint));
                        // the entries of one mark become one with the time `prune` goes by: the
                        // earliest, or none if one of them has none
                        _ = info
                            .to_read
                            .entry(p.mark)
                            .and_modify(|time| *time = p.time.min(*time))
                            .or_insert(p.time);
                        changed = true;
                    } else if info.kept.stand_in_for(p.mark, !p.blobs.is_empty(), p.time) {
                        // this entry repeats one already kept => remove it
                        changed = true;
                    } else {
                        // keep this pack as-is in the index
                        info.kept.0.push((p.mark, !p.blobs.is_empty(), p.time));
                        new_index.add(p);
                    }
                }
            }
        }
        (new_index, changed)
    }

    /// Keeps only the packs whose header must be read. Those no index names get the mark
    /// `unindexed`.
    fn finalize(&mut self, unindexed: IndexMarkType) {
        let now = Timestamp::now();
        self.packs.retain(|id, info| {
            let PackCheckerInfo { kept, to_read, .. } = info;
            to_read.retain(|mark, time| !kept.stand_in_for(*mark, true, *time));
            for (mark, time) in to_read.iter_mut() {
                // `prune` sets a missing time only in an index file it rewrites, which may be
                // never. The mark is older than `now`, so waiting from `now` on is long enough.
                // Beside a kept entry `prune` would go by that one's earlier time instead.
                if mark.has_mark() && !kept.has_mark(*mark) {
                    *time = time.or(Some(now));
                }
            }
            if to_read.is_empty() && kept.0.is_empty() {
                info!("pack {id} is missing in index, will read header");
                _ = to_read.insert(unindexed, None);
            }
            !to_read.is_empty()
        });
    }

    fn packs_to_read(&self) -> impl ExactSizeIterator<Item = PackId> + Clone {
        self.packs.keys().copied()
    }

    fn len(&self) -> usize {
        self.packs.len()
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
        collector.extend(checker.check_index(index?.1, false).0.all_packs());
    }
    // A pack no index names stays marked here: a backup must not reuse its blobs, as this index is
    // not saved.
    checker.finalize(IndexMarkType::Recover);
    p.finish();

    repo.warm_up_wait(checker.packs_to_read())?;

    let p = repo.progress_counter("reading pack headers");

    p.set_length(checker.len());

    for (id, info) in checker.packs {
        debug!("reading pack {id}...");
        let blobs = PackHeader::from_file(be, id, info.size_hint, info.size)?.into_blobs();
        collector.extend(info.to_read.into_iter().map(|(mark, time)| IndexPack {
            id,
            blobs: blobs.clone(),
            time,
            mark,
            ..Default::default()
        }));
        p.inc(1);
    }
    p.finish();

    Ok(GlobalIndex::new_from_index(collector.into_index()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Id, blob::BlobType};

    const MARKS: [IndexMarkType; 3] = [
        IndexMarkType::Recover,
        IndexMarkType::None,
        IndexMarkType::Delete,
    ];

    /// The entry of a pack of one blob, or without `blobs` the one a prune writes for a pack no
    /// index names.
    fn entry(id: PackId, mark: IndexMarkType, blobs: bool) -> IndexPack {
        let mut pack = IndexPack {
            id,
            size: Some(1_000),
            time: Some(Timestamp::UNIX_EPOCH),
            mark,
            ..Default::default()
        };
        if blobs {
            pack.add(Id::random().into(), BlobType::Data, 0, 900, None);
        }
        pack
    }

    /// Checks one index file per entry, in order, where every pack has `size`, and returns which
    /// entries were kept and the packs left to read.
    fn check(size: u32, entries: &[IndexPack]) -> (Vec<bool>, HashMap<PackId, PackCheckerInfo>) {
        let mut checker = PackChecker::from_iter(entries.iter().map(|pack| (pack.id, size)));
        let kept = entries
            .iter()
            .map(|pack| {
                let mut file = IndexFile::default();
                file.add(pack.clone());
                let (index, changed) = checker.check_index(file, false);
                assert_eq!(changed, index.is_empty());
                !changed
            })
            .collect();
        checker.finalize(IndexMarkType::None);
        (kept, checker.packs)
    }

    #[test]
    fn entries_of_different_marks_are_all_kept_in_any_order() {
        let id = PackId::from(Id::random());
        for first in MARKS {
            for second in MARKS.into_iter().filter(|mark| *mark != first) {
                for blobs in [[false, true], [true, false], [true, true]] {
                    let entries = [entry(id, first, blobs[0]), entry(id, second, blobs[1])];
                    let (kept, to_read) = check(1_000, &entries);
                    assert_eq!(kept, [true, true], "{first:?}, {second:?}, {blobs:?}");
                    assert!(to_read.is_empty());
                }
            }
        }
    }

    #[test]
    fn an_entry_without_blobs_does_not_stand_in_for_one_with_blobs() {
        let id = PackId::from(Id::random());
        for mark in MARKS {
            let [without, with] = [false, true].map(|blobs| entry(id, mark, blobs));
            let (kept, to_read) = check(1_000, &[without.clone(), with.clone()]);
            assert_eq!(kept, [true, true], "{mark:?}");
            assert!(to_read.is_empty());
            let (kept, to_read) = check(1_000, &[with, without]);
            assert_eq!(kept, [true, false], "{mark:?}");
            assert!(to_read.is_empty());
        }
    }

    #[test]
    fn a_repeated_entry_is_dropped() {
        let id = PackId::from(Id::random());
        for mark in MARKS {
            for blobs in [false, true] {
                let pack = entry(id, mark, blobs);
                let (kept, to_read) = check(1_000, &[pack.clone(), pack]);
                assert_eq!(kept, [true, false], "{mark:?}, {blobs}");
                assert!(to_read.is_empty());
            }
        }
    }

    #[test]
    fn a_pack_of_another_size_is_read_and_keeps_its_marks_and_their_earliest_time() {
        let id = PackId::from(Id::random());
        let marked = |mark, second: Option<i64>| IndexPack {
            time: second.map(|second| Timestamp::from_second(second).unwrap()),
            ..entry(id, mark, true)
        };
        let entries = [
            marked(IndexMarkType::Delete, Some(1)),
            marked(IndexMarkType::Delete, Some(2)),
            marked(IndexMarkType::Recover, Some(3)),
            marked(IndexMarkType::None, None),
        ];
        let (kept, to_read) = check(2_000, &entries);
        assert_eq!(kept, [false; 4]);
        assert_eq!(to_read.len(), 1);
        let info = &to_read[&id];
        assert_eq!(info.size, 2_000);
        assert!(info.size_hint.is_some());
        let expected = [&entries[2], &entries[3], &entries[0]].map(|pack| (pack.mark, pack.time));
        assert_eq!(info.to_read, BTreeMap::from(expected));
    }

    #[test]
    fn an_entry_of_another_size_beside_one_kept_is_not_read() {
        let id = PackId::from(Id::random());
        for mark in MARKS {
            let kept = entry(id, mark, true);
            let other_size = IndexPack {
                size: Some(2_000),
                ..kept.clone()
            };
            let (kept, to_read) = check(1_000, &[kept, other_size]);
            assert_eq!(kept, [true, false], "{mark:?}");
            assert!(to_read.is_empty(), "{mark:?}");
        }
    }

    /// The entry `prune` goes by is left: the earliest, where one without a time comes first.
    #[test]
    fn a_marked_entry_is_dropped_only_for_one_no_later() {
        let id = PackId::from(Id::random());
        let at = |second| Some(Timestamp::from_second(second).unwrap());
        for mark in [IndexMarkType::Delete, IndexMarkType::Recover] {
            let marked = |blobs, time| IndexPack {
                time,
                ..entry(id, mark, blobs)
            };
            let entries = [
                marked(false, at(2)),
                marked(true, at(3)),
                marked(true, at(1)),
                marked(true, at(2)),
                marked(false, at(1)),
                marked(true, None),
                marked(true, None),
            ];
            let (kept, to_read) = check(1_000, &entries);
            assert_eq!(kept, [true, true, true, false, false, true, false]);
            assert!(to_read.is_empty());
        }
    }

    /// `prune` sets a missing time only in an index file it rewrites, so a mark could stay without
    /// one, and be neither deleted nor recovered.
    #[test]
    fn a_rebuilt_mark_without_a_time_gets_the_time_of_the_repair() {
        let id = PackId::from(Id::random());
        for mark in [IndexMarkType::Delete, IndexMarkType::Recover] {
            let timed = entry(id, mark, true);
            let untimed = IndexPack {
                time: None,
                ..timed.clone()
            };
            for entries in [
                vec![untimed.clone()],
                vec![timed.clone(), untimed.clone()],
                vec![untimed.clone(), timed.clone()],
            ] {
                let before = Timestamp::now();
                let (_, to_read) = check(2_000, &entries);
                let time = to_read[&id].to_read[&mark].expect("the mark has a time");
                assert!(before <= time && time <= Timestamp::now(), "{mark:?}");
            }

            // beside a kept entry with a time the mark stays without one, as `prune` goes by it
            let other_size = IndexPack {
                size: Some(2_000),
                ..untimed
            };
            let (kept, to_read) = check(1_000, &[timed, other_size]);
            assert_eq!(kept, [true, false], "{mark:?}");
            assert_eq!(to_read[&id].to_read, BTreeMap::from([(mark, None)]));
        }
    }

    #[test]
    fn a_pack_no_index_names_is_read_and_gets_the_mark_asked_for() {
        for mark in MARKS {
            let id = PackId::from(Id::random());
            let mut checker = PackChecker::from_iter([(id, 10)]);
            checker.finalize(mark);
            assert_eq!(checker.len(), 1);
            assert_eq!(checker.packs[&id].to_read, BTreeMap::from([(mark, None)]));
        }
    }
}
