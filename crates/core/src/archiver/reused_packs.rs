//! Checks before a snapshot is saved that the packs its backup built on still exist.
//!
//! A backup reuses the data it finds in the index it loaded at its start. Another client's prune
//! may delete that data meanwhile: it waits `keep_marked` between marking a pack and deleting it,
//! which a backup can outlast, as on a computer that sleeps, and which a wrong clock can shorten.
//! The same prune can delete the packs a backup writes itself, since no snapshot names them yet.

use std::collections::{BTreeMap, BTreeSet};

use log::warn;

use crate::{
    backend::{FileType, decrypt::DecryptReadBackend, node::NodeType},
    blob::{
        BlobId, BlobType,
        tree::{TreeId, TreeStreamerOnce},
    },
    error::{ErrorKind, RusticError, RusticResult},
    index::{
        GlobalIndex, ReadIndex,
        binarysorted::{IndexCollector, IndexType},
    },
    progress::Progress,
    repofile::{
        indexfile::{IndexFile, IndexId, IndexMarkType},
        packfile::PackId,
    },
};

/// Data a backup built on has gone from the repository, so its snapshot was not saved.
///
/// It is the source of the error the backup ends with.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
#[error("data this backup built on is no longer in the repository{}",
    if *.still_indexed { ", though the index still names it" } else { "" })]
#[non_exhaustive]
pub struct ReusedDataGone {
    /// Whether the index still names the data. A prune takes a pack out of the index before it
    /// deletes it, so the next backup stores that data again. A pack that went in any other way is
    /// still in the index, and each backup builds on it until the index is repaired.
    pub still_indexed: bool,
}

/// The missing packs that hold each blob, and whether a listed index file says so.
type Doubtful = BTreeMap<(BlobType, BlobId), Vec<(PackId, bool)>>;

impl ReusedDataGone {
    fn into_error(self) -> Box<RusticError> {
        let err = RusticError::with_source(
            ErrorKind::Repository,
            "Data this backup built on was removed from the repository while it ran. No snapshot was saved.",
            self,
        );
        if self.still_indexed {
            err.append_guidance_line(
                "The index still names the data, so please repair the index and run the backup again.",
            )
        } else {
            err.append_guidance_line("Please run the backup again, which stores the data anew.")
        }
    }
}

/// Checks that the data of the snapshot about to be saved is in the repository.
///
/// It costs one listing of the packs while each pack is there. Only where one is missing does it
/// find out whether this snapshot needs it: it then reads the index again, which holds the ids of
/// all data blobs a second time, and each tree of the snapshot.
///
/// A pack a listing does not name yet is no missing one, so what decides is a read of it. A pack
/// marked for deletion is still there; the next prune finds the snapshot and recovers it.
///
/// Nor may a listing of the index name the files this backup has just written, so those are read by
/// their ids. One that is gone was replaced by a prune, whose files name its packs.
///
/// # Arguments
///
/// * `be` - The backend to read from.
/// * `reused` - The packs the backup's index named as it began.
/// * `written` - The packs the backup wrote.
/// * `saved` - The index files the backup wrote, which name the packs it wrote.
/// * `tree` - The snapshot's root tree.
///
/// # Errors
///
/// * [`ReusedDataGone`] if the snapshot needs data that is gone.
/// * If the packs could not be listed, or where one is missing the index or a tree not be read.
pub(crate) fn check_reused_packs(
    be: &impl DecryptReadBackend,
    reused: &[PackId],
    written: &[PackId],
    saved: &[IndexId],
    tree: TreeId,
) -> RusticResult<()> {
    if reused.is_empty() && written.is_empty() {
        return Ok(());
    }
    let mut listed: Vec<_> = be
        .list(FileType::Pack)?
        .into_iter()
        .map(PackId::from)
        .collect();
    listed.sort_unstable();
    let missing = |pack: &PackId| listed.binary_search(pack).is_err();
    let count = reused.iter().chain(written).filter(|p| missing(p)).count();
    if count == 0 {
        return Ok(());
    }
    warn!("{count} packs are missing, checking whether this snapshot needs one");

    let (index, mut doubtful) = read_index(be, saved, missing)?;
    let index = GlobalIndex::new_from_index(index.into_index());

    let mut known = BTreeMap::new();
    let mut check = |tpe, id: BlobId| -> RusticResult<()> {
        if index.has(tpe, &id) {
            return Ok(());
        }
        let packs = doubtful.remove(&(tpe, id)).unwrap_or_default();
        for (pack, _) in &packs {
            let exists = match known.get(pack) {
                Some(exists) => *exists,
                None => *known.entry(*pack).or_insert(exists(be, pack)?),
            };
            if exists {
                _ = doubtful.insert((tpe, id), packs);
                return Ok(());
            }
        }
        Err(ReusedDataGone {
            still_indexed: packs.iter().any(|(_, listed)| *listed),
        }
        .into_error())
    };

    check(BlobType::Tree, BlobId::from(*tree))?;
    // a tree's own blobs are checked before the trees below it are asked for
    let trees = TreeStreamerOnce::new(be, &index, vec![tree], Progress::hidden())?;
    for item in trees {
        let (_, tree) = item?;
        for node in tree.nodes {
            match node.node_type {
                NodeType::File => {
                    for id in node.content.iter().flatten() {
                        check(BlobType::Data, BlobId::from(**id))?;
                    }
                }
                NodeType::Dir => {
                    if let Some(subtree) = node.subtree {
                        check(BlobType::Tree, BlobId::from(*subtree))?;
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Reads the index with the files `saved`, whether a listing names them or not, and the blobs of
/// the `missing` packs apart: each the listing of the packs lacks, also one that only this index
/// names, as another client's.
///
/// # Errors
///
/// * If the index could not be read.
fn read_index(
    be: &impl DecryptReadBackend,
    saved: &[IndexId],
    missing: impl Fn(&PackId) -> bool,
) -> RusticResult<(IndexCollector, Doubtful)> {
    // The missing packs count as marked: their trees are found, but `has` does not find them.
    let add = |(index, doubtful): &mut (IndexCollector, Doubtful), file: IndexFile, listed| {
        index.extend(file.all_packs().map(|mut pack| {
            pack.mark = if missing(&pack.id) {
                for blob in &pack.blobs {
                    doubtful
                        .entry((blob.tpe, blob.id))
                        .or_default()
                        .push((pack.id, listed));
                }
                IndexMarkType::Delete
            } else {
                IndexMarkType::None
            };
            pack
        }));
    };
    let (mut state, unread) = be.read_all_listed::<IndexFile, _>(
        &Progress::hidden(),
        || {
            let state = (IndexCollector::new(IndexType::DataIds), Doubtful::default());
            (state, saved.iter().copied().collect::<BTreeSet<_>>())
        },
        |(state, unread), id, file| {
            _ = unread.remove(&id);
            add(state, file, true);
            Ok(())
        },
    )?;
    for id in unread {
        match be.get_file(&id) {
            Ok(file) => add(&mut state, file, false),
            Err(err) if err.is_fatal() => return Err(err),
            Err(err) => {
                let Some(listed) = be.list_after_failure(FileType::Index)? else {
                    return Err(err);
                };
                if listed.contains(&id) {
                    return Err(err);
                }
                be.passed_failed_read(FileType::Index, &id);
            }
        }
    }
    Ok(state)
}

/// Whether a pack that a listing did not name exists.
///
/// # Errors
///
/// * If the read is refused because the command is to end.
/// * The read's error, if the packs cannot be listed after it, or the repository is not there.
fn exists(be: &impl DecryptReadBackend, pack: &PackId) -> RusticResult<bool> {
    // past the cache, which may hold a pack the repository no longer has
    let Err(err) = be.read_partial(FileType::Pack, pack, false, 0, 1) else {
        return Ok(true);
    };
    if err.is_fatal() {
        return Err(err);
    }
    let Some(listed) = be.list_after_failure(FileType::Pack)? else {
        return Err(err);
    };
    // the listing decides, so the failed read ends nothing
    be.passed_failed_read(FileType::Pack, pack);
    Ok(listed.into_iter().any(|id| PackId::from(id) == *pack))
}
