//! `repair snapshots` subcommand
use derive_setters::Setters;
use log::{info, warn};

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use crate::{
    backend::{
        FileType,
        decrypt::{DecryptReadBackend, DecryptWriteBackend},
        node::NodeType,
    },
    blob::tree::modify::{
        ModifierAction, ModifierChange, NodeAction, TreeAction, TreeModifier, Visitor,
    },
    blob::tree::{Tree, TreeId},
    error::{ErrorKind, RusticError, RusticResult},
    index::ReadGlobalIndex,
    repofile::{Node, SnapshotFile, StringList, snapshotfile::SnapshotId},
    repository::{IndexedFull, Repository},
};

#[cfg_attr(feature = "clap", derive(clap::Parser))]
#[derive(Debug, Setters)]
#[setters(into)]
#[non_exhaustive]
/// Options for the `repair snapshots` command
pub struct RepairSnapshotsOptions {
    /// Also remove defect snapshots
    ///
    /// # Warning
    ///
    /// * This can result in data loss!
    #[cfg_attr(feature = "clap", clap(long))]
    pub delete: bool,

    /// Append this suffix to repaired directory or file name
    #[cfg_attr(
        feature = "clap",
        clap(long, value_name = "SUFFIX", default_value = ".repaired")
    )]
    pub suffix: String,

    /// Tag list to set on repaired snapshots (can be specified multiple times)
    #[cfg_attr(
        feature = "clap",
        clap(long, value_name = "TAG[,TAG,..]", default_value = "repaired")
    )]
    pub tag: Vec<StringList>,
}

impl Default for RepairSnapshotsOptions {
    fn default() -> Self {
        Self {
            delete: true,
            suffix: ".repaired".to_string(),
            tag: vec![StringList(BTreeSet::from(["repaired".to_string()]))],
        }
    }
}

pub(crate) struct RepairState<'a, I: ReadGlobalIndex> {
    opts: &'a RepairSnapshotsOptions,
    index: &'a I,
    changed: BTreeMap<TreeId, TreeId>,
    unchanged: BTreeSet<TreeId>,
    delete: Vec<SnapshotId>,
    /// Trees taken for lost because a read failed, which says so only while the backend answers
    unread: Vec<TreeId>,
}

impl<'a, I: ReadGlobalIndex> RepairState<'a, I> {
    fn new(opts: &'a RepairSnapshotsOptions, index: &'a I) -> Self {
        Self {
            opts,
            index,
            changed: BTreeMap::new(),
            unchanged: BTreeSet::new(),
            delete: Vec::new(),
            unread: Vec::new(),
        }
    }

    /// Makes sure that the trees whose read failed are lost, once all snapshots are processed.
    ///
    /// A backend that no longer answers, or a repository that is not there, says nothing about a
    /// tree. The config is asked for, once, as every repository has one and no client removes it.
    /// Each of the trees is then read again, so that a connection or a volume that was away for a
    /// while in between costs none. Any other failed read counts as a lost pack: an application
    /// that can tell it from a pause of the network refuses the read as fatal.
    ///
    /// # Errors
    ///
    /// * If the backend refuses the request because the command is to end.
    /// * If the config cannot be listed.
    /// * If a tree can be read now.
    fn confirm_unread(&self, be: &impl DecryptReadBackend) -> RusticResult<()> {
        if self.unread.is_empty() {
            return Ok(());
        }
        if be.list(FileType::Config)?.is_empty() {
            return Err(RusticError::new(
                ErrorKind::Backend,
                "Trees could not be read, and the repository's config is gone, so the repository is not there. The repair has removed no snapshot.",
            ));
        }
        for id in &self.unread {
            match Tree::from_backend(be, self.index, *id) {
                Err(err) if err.is_fatal() => return Err(err),
                Err(err) if !err.is_undecodable() => {}
                _ => {
                    return Err(RusticError::new(
                        ErrorKind::Backend,
                        "Tree `{tree_id}` could not be read at first and arrived when read again, so the backend did not answer for a while. The repair has removed no snapshot.",
                    )
                    .attach_context("tree_id", id.to_string())
                    .append_guidance_line("Repair the snapshots again."));
                }
            }
        }
        Ok(())
    }
}

impl<I: ReadGlobalIndex> Visitor for RepairState<'_, I> {
    fn pre_process(&self, _path: &PathBuf, id: TreeId) -> ModifierAction {
        if self.unchanged.contains(&id) {
            ModifierAction::Change(ModifierChange::Unchanged)
        } else if let Some(r) = self.changed.get(&id) {
            ModifierAction::Change(ModifierChange::Changed(*r))
        } else {
            ModifierAction::Process(id)
        }
    }
    fn pre_process_tree(
        &mut self,
        id: TreeId,
        tree: RusticResult<Tree>,
    ) -> RusticResult<TreeAction> {
        // Only a tree that is lost may be replaced by an empty one: the original snapshot goes
        // afterwards, and a prune then deletes what only that tree names.
        let err = match tree {
            Ok(tree) => return Ok(TreeAction::ProcessUnchangedTree(tree)),
            Err(err) => err,
        };
        // the command is to end
        if err.is_fatal() {
            return Err(err);
        }
        // The tree is whole, as its content has its id, and another program or version may read it.
        if err.is_undecodable() {
            return Err(err.append_guidance_line(
                "The tree is not damaged, but this version cannot read it. The repair stops rather than replace it by an empty one, and has removed no snapshot.",
            ));
        }
        // Neither a tree in no index nor one whose data arrived damaged was failed by the backend.
        if !err.is_damaged_blob() && self.index.has_tree(&id) {
            self.unread.push(id);
        }
        warn!("tree {id}: {}", err.display_log());
        Ok(TreeAction::ProcessChangedTree(Tree::new()))
    }

    fn process_node(&mut self, _path: &PathBuf, mut node: Node, _id: TreeId) -> NodeAction {
        match node.node_type {
            NodeType::File => {
                let mut file_changed = false;
                let mut new_content = Vec::new();
                let mut new_size = 0;
                if let Some(content) = node.content.take() {
                    for blob in content {
                        self.index.get_data(&blob).map_or_else(
                            || {
                                file_changed = true;
                            },
                            |ie| {
                                new_content.push(blob);
                                new_size += u64::from(ie.data_length());
                            },
                        );
                    }
                } else {
                    file_changed = true;
                }
                if file_changed {
                    warn!("file {}: contents are missing", node.name);
                    node.name += &self.opts.suffix;
                } else if new_size != node.meta.size {
                    info!("file {}: corrected file size", node.name);
                    file_changed = true;
                }
                node.content = Some(new_content);
                node.meta.size = new_size;
                NodeAction::Node(node, file_changed)
            }
            NodeType::Dir => {
                if let Some(subtree) = node.subtree {
                    NodeAction::VisitTree(subtree, node, false)
                } else {
                    NodeAction::CreateTree(node)
                }
            }
            _ => NodeAction::Node(node, false), // Other types: no check needed
        }
    }
    fn post_process(&mut self, _path: PathBuf, id: TreeId, new_id: Option<TreeId>, _tree: &Tree) {
        if let Some(new_id) = new_id {
            _ = self.changed.insert(id, new_id);
        } else {
            _ = self.unchanged.insert(id);
        }
    }
}

/// Runs the `repair snapshots` command
///
/// # Type Parameters
///
/// * `P` - The progress bar type
/// * `S` - The type of the indexed tree.
///
/// # Arguments
///
/// * `repo` - The repository to repair
/// * `opts` - The repair options to use
/// * `snapshots` - The snapshots to repair
/// * `dry_run` - Whether to actually modify the repository or just print what would be done
pub(crate) fn repair_snapshots<S: IndexedFull>(
    repo: &Repository<S>,
    opts: &RepairSnapshotsOptions,
    snapshots: Vec<SnapshotFile>,
    dry_run: bool,
) -> RusticResult<()> {
    let be = repo.dbe();
    let config_file = repo.config();

    if opts.delete && config_file.append_only == Some(true) {
        return Err(RusticError::new(
            ErrorKind::AppendOnly,
            "Removing snapshots is not allowed in append-only repositories. Please disable append-only mode first, if you know what you are doing. Aborting.",
        ));
    }

    let mut state = RepairState::new(opts, repo.index());
    let modifier = TreeModifier::new(be, repo.index(), config_file, dry_run)?;
    // The repaired snapshots are saved once the packs and the index holding their new trees
    // are written, as rewrite and restic do: a copy saved before would name trees in no index
    // until then, or for good after a failed write or a stop.
    let mut repaired = Vec::new();

    for mut snap in snapshots {
        let snap_id = snap.id;
        info!("processing snapshot {snap_id}");
        // match repair_tree(
        //     repo.dbe(),
        //     opts,
        //     repo.index(),
        //    &packer,
        //     Some(snap.tree),
        //     &mut state,
        //     dry_run,
        // )? {
        //     (Changed::None, _) => {
        let change = modifier
            .modify_tree(PathBuf::new(), snap.tree, &mut state)
            .map_err(|err| {
                if err.is_undecodable() {
                    err.append_guidance_line("It belongs to snapshot `{snapshot_id}`. Repair with a newer version, or forget that snapshot and repair the others.")
                        .attach_context("snapshot_id", snap_id.to_string())
                } else {
                    err
                }
            })?;
        match change {
            ModifierChange::Unchanged => {
                info!("snapshot {snap_id} is ok.");
            }
            ModifierChange::Removed => {
                warn!("snapshot {snap_id}: root tree is damaged -> marking for deletion!");
                state.delete.push(snap_id);
            }
            ModifierChange::Changed(id) => {
                // change snapshot tree
                if snap.original.is_none() {
                    snap.original = Some(snap.id);
                }
                _ = snap.set_tags(opts.tag.clone());
                snap.tree = id;
                if dry_run {
                    info!("would have modified snapshot {snap_id}.");
                } else {
                    repaired.push(snap);
                }
                state.delete.push(snap_id);
            }
        }
    }
    // before anything names or replaces a tree
    state.confirm_unread(be)?;
    modifier.finalize()?;

    for snap in repaired {
        let new_id = be.save_file(&snap)?;
        info!("saved modified snapshot {} as {new_id}.", snap.id);
    }

    if opts.delete {
        if dry_run {
            info!("would have removed {} snapshots.", state.delete.len());
        } else {
            be.delete_list(
                true,
                state.delete.iter(),
                repo.progress_counter("remove defect snapshots"),
            )?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use rstest::rstest;

    use super::*;
    use crate::{
        Credentials, Id, KeyOptions, RepositoryBackends, RepositoryOptions,
        backend::{MockBackend, ReadBackend, WriteBackend, memory_backend},
        blob::{
            BlobId, BlobType, DataId,
            packer::{PackSizer, Packer},
        },
        commands::config::ConfigOptions,
        crypto::hasher::hash,
        error::Severity,
        index::indexer::Indexer,
        index::{
            GlobalIndex,
            binarysorted::{IndexCollector, IndexType},
        },
        repofile::{MasterKey, PathList, indexfile::IndexPack},
        repository::OpenStatus,
    };

    #[test]
    fn test_process_node_file_without_content_does_not_panic() {
        let opts = RepairSnapshotsOptions::default();
        let index = GlobalIndex::new_from_index(IndexCollector::new(IndexType::Full).into_index());
        let mut state = RepairState::new(&opts, &index);

        let node = Node {
            name: "corrupt_file".to_string(),
            node_type: NodeType::File,
            content: None,
            ..Default::default()
        };

        let action = state.process_node(&PathBuf::new(), node, TreeId::default());
        match action {
            NodeAction::Node(repaired_node, changed) => {
                assert!(changed);
                assert_eq!(repaired_node.name, "corrupt_file.repaired");
                assert_eq!(repaired_node.content, Some(Vec::new()));
                assert_eq!(repaired_node.meta.size, 0);
            }
            _ => panic!("expected NodeAction::Node"),
        }
    }

    #[test]
    fn test_process_node_corrects_file_size() {
        let blob = DataId::default();
        let mut pack = IndexPack::default();
        // an uncompressed blob with 10 bytes of data and 32 bytes of encryption overhead
        pack.add(blob.into(), BlobType::Data, 0, 42, None);
        let mut collector = IndexCollector::new(IndexType::Full);
        collector.extend([pack]);

        let opts = RepairSnapshotsOptions::default();
        let index = GlobalIndex::new_from_index(collector.into_index());
        let mut state = RepairState::new(&opts, &index);

        let mut node = Node {
            name: "file".to_string(),
            node_type: NodeType::File,
            content: Some(vec![blob]),
            ..Default::default()
        };
        node.meta.size = 100;

        // The first run corrects the size, the second one has nothing left to do.
        for expect_changed in [true, false] {
            let action = state.process_node(&PathBuf::new(), node, TreeId::default());
            let NodeAction::Node(repaired_node, changed) = action else {
                panic!("expected NodeAction::Node");
            };
            assert_eq!(changed, expect_changed);
            assert_eq!(repaired_node.name, "file");
            assert_eq!(repaired_node.content, Some(vec![blob]));
            assert_eq!(repaired_node.meta.size, 10);
            node = repaired_node;
        }
    }

    /// A repository in memory with one snapshot, whose tree holds a folder. `folder` is the
    /// folder's tree as stored, or `None` for one the repository does not hold.
    fn repository_with_a_folder(
        folder: Option<&[u8]>,
    ) -> RusticResult<(Arc<dyn WriteBackend>, Repository<OpenStatus>, SnapshotFile)> {
        let back: Arc<dyn WriteBackend> = Arc::new(memory_backend());
        let (repo, snapshot) = repository_with_folders(back.clone(), &[folder])?;
        Ok((back, repo, snapshot))
    }

    /// A repository in `back` with one snapshot, whose tree holds `folders`, each as
    /// `repository_with_a_folder` takes it.
    fn repository_with_folders(
        back: Arc<dyn WriteBackend>,
        folders: &[Option<&[u8]>],
    ) -> RusticResult<(Repository<OpenStatus>, SnapshotFile)> {
        let repo = Repository::new(
            &RepositoryOptions::default().no_cache(true),
            &RepositoryBackends::new(back, None),
        )?
        .init(
            &Credentials::Masterkey(MasterKey::new()),
            &KeyOptions::default(),
            &ConfigOptions::default(),
        )?;

        let indexer = Indexer::new(repo.dbe().clone()).into_shared();
        let packer = Packer::new(
            repo.dbe().clone(),
            BlobType::Tree,
            indexer.clone(),
            PackSizer::fixed(1024 * 1024),
        )?;
        let mut root = Tree::new();
        for (number, folder) in folders.iter().enumerate() {
            let id = folder.map_or_else(Id::random, hash);
            if let Some(folder) = folder {
                packer.add(Bytes::copy_from_slice(folder), BlobId::from(id))?;
            }
            root.add(Node {
                name: match number {
                    0 => "folder".to_string(),
                    number => format!("folder-{number}"),
                },
                node_type: NodeType::Dir,
                subtree: Some(TreeId::from(id)),
                ..Default::default()
            });
        }
        let (root, root_id) = root.serialize().unwrap();
        packer.add(root.into(), BlobId::from(*root_id))?;
        _ = packer.finalize()?;
        indexer.write().unwrap().finalize()?;

        let mut snapshot = SnapshotFile {
            tree: root_id,
            ..Default::default()
        };
        snapshot
            .paths
            .set_paths(&PathList::from_string("/folder")?.paths())
            .unwrap();
        snapshot.id = repo.dbe().save_file(&snapshot)?.into();
        Ok((repo, snapshot))
    }

    /// A tree that arrived whole and is no tree to this version stops the repair, which writes
    /// nothing and keeps the original.
    #[rstest]
    #[case::a_field_of_another_type(br#"{"nodes":[{"name":"a","type":"file","size":"three"}]}"#)]
    #[case::an_unknown_type(br#"{"nodes":[{"name":"a","type":"whiteout"}]}"#)]
    #[case::no_json(b"tree")]
    fn a_tree_that_does_not_decode_stops_the_repair(
        #[case] folder: &[u8],
        #[values(true, false)] dry_run: bool,
    ) -> RusticResult<()> {
        let (back, repo, snapshot) = repository_with_a_folder(Some(folder))?;
        let files = |tpe| back.list_with_size(tpe);
        let types = [FileType::Snapshot, FileType::Index, FileType::Pack];
        let before = types.map(|tpe| files(tpe).unwrap());

        let repo = repo.to_indexed()?;
        let err = repo
            .repair_snapshots(&RepairSnapshotsOptions::default(), vec![snapshot], dry_run)
            .unwrap_err();

        assert!(
            err.message()
                .contains(&TreeId::from(hash(folder)).to_string()),
            "{err}"
        );
        assert_eq!(types.map(|tpe| files(tpe).unwrap()), before);
        Ok(())
    }

    /// A tree no pack holds is lost, and is replaced by an empty one in a copy.
    #[test]
    fn a_missing_tree_is_replaced_by_an_empty_one() -> RusticResult<()> {
        let (_, repo, snapshot) = repository_with_a_folder(None)?;
        let original = snapshot.id;
        let repo = repo.to_indexed()?;
        repo.repair_snapshots(&RepairSnapshotsOptions::default(), vec![snapshot], false)?;

        let repo = repo.to_indexed()?;
        let snapshots = repo.get_all_snapshots()?;
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].original, Some(original));
        let folder = repo.node_from_path(snapshots[0].tree, "folder".as_ref())?;
        assert_eq!(repo.get_tree(&folder.subtree.unwrap())?.nodes, []);
        Ok(())
    }

    /// What a repair takes for lost with the failure `err` of the read of a tree the index holds or
    /// not: `None` if it stops there, or whether it has to ask the backend at the end.
    fn asks_later(err: Box<RusticError>, indexed: bool) -> Option<bool> {
        let id = TreeId::from(Id::random());
        let mut collector = IndexCollector::new(IndexType::Full);
        if indexed {
            let mut pack = IndexPack::default();
            pack.add(BlobId::from(*id), BlobType::Tree, 0, 100, None);
            collector.extend(vec![pack]);
        }
        let opts = RepairSnapshotsOptions::default();
        let index = GlobalIndex::new_from_index(collector.into_index());
        let mut state = RepairState::new(&opts, &index);
        match state.pre_process_tree(id, Err(err)) {
            Ok(TreeAction::ProcessChangedTree(tree)) => {
                assert_eq!(tree.nodes, []);
                Some(!state.unread.is_empty())
            }
            Ok(TreeAction::ProcessUnchangedTree(_)) => panic!("no tree was read"),
            Err(_) => None,
        }
    }

    /// A read refused as the command is to end stops the repair at once. A failed read is looked
    /// at again at the end, but not a tree in no index or one that arrived damaged.
    #[test]
    fn only_a_failed_read_asks_the_backend_again() {
        let failed = || RusticError::new(ErrorKind::Backend, "read failed");
        let damaged =
            || RusticError::new(ErrorKind::Verification, "damaged").attach_error_code("C004");
        let refused = failed().attach_severity(Severity::Fatal);
        assert_eq!(asks_later(refused, true), None);
        assert_eq!(asks_later(failed(), true), Some(true));
        assert_eq!(asks_later(failed(), false), Some(false));
        assert_eq!(asks_later(damaged(), true), Some(false));
    }

    /// What happened to the pack holding the folders' trees.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Pack {
        /// Gone, with the repository still there
        Lost,
        /// Not read at first, and read later on
        Away,
        /// Gone with the whole repository
        RepositoryGone,
        /// Gone, and the backend answers nothing any more
        NoAnswer,
    }

    /// Fifty folders whose trees were in one pack that cannot be read. They are replaced only if
    /// the pack is lost, and the config is listed once for all of them.
    #[rstest]
    fn trees_that_cannot_be_read_are_replaced_only_if_lost(
        #[values(Pack::Lost, Pack::Away, Pack::RepositoryGone, Pack::NoAnswer)] pack: Pack,
    ) -> RusticResult<()> {
        use std::sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };

        let files: Arc<dyn WriteBackend> = Arc::new(memory_backend());
        let failing = Arc::new(AtomicBool::new(false));
        let configs = Arc::new(AtomicUsize::new(0));
        let mut back = MockBackend::new();
        _ = back.expect_location().return_const("memory");
        _ = back.expect_forget_cached().return_const(false);
        let inner = files.clone();
        _ = back.expect_create().returning(move || inner.create());
        let inner = files.clone();
        _ = back
            .expect_read_full()
            .returning(move |tpe, id| inner.read_full(tpe, id));
        let (inner, fails, seen) = (
            files.clone(),
            failing.clone(),
            Mutex::new(BTreeSet::<u32>::new()),
        );
        _ = back
            .expect_read_partial()
            .returning(move |tpe, id, cacheable, offset, length| {
                // the root is read, and comes last in its pack
                let folder = length < 1000;
                if fails.load(Ordering::SeqCst)
                    && folder
                    && (pack != Pack::Away || seen.lock().unwrap().insert(offset))
                {
                    return Err(RusticError::new(ErrorKind::Backend, "no such file"));
                }
                inner.read_partial(tpe, id, cacheable, offset, length)
            });
        let (inner, fails, asked) = (files.clone(), failing.clone(), configs.clone());
        _ = back.expect_list_with_size().returning(move |tpe| {
            if fails.load(Ordering::SeqCst) && tpe == FileType::Config {
                _ = asked.fetch_add(1, Ordering::SeqCst);
                match pack {
                    Pack::RepositoryGone => return Ok(Vec::new()),
                    Pack::NoAnswer => {
                        return Err(RusticError::new(ErrorKind::Backend, "connection refused"));
                    }
                    Pack::Lost | Pack::Away => {}
                }
            }
            inner.list_with_size(tpe)
        });
        let inner = files.clone();
        _ = back
            .expect_write_bytes()
            .returning(move |tpe, id, cacheable, content| {
                inner.write_bytes(tpe, id, cacheable, content)
            });
        let inner = files.clone();
        _ = back
            .expect_remove()
            .returning(move |tpe, id, cacheable| inner.remove(tpe, id, cacheable));

        let folders: Vec<_> = (0..50)
            .map(|folder| format!(r#"{{"nodes":[{{"name":"{folder}","type":"file"}}]}}"#))
            .collect();
        let folders: Vec<_> = folders
            .iter()
            .map(|folder| Some(folder.as_bytes()))
            .collect();
        let (repo, snapshot) = repository_with_folders(Arc::new(back), &folders)?;
        let original = snapshot.id;
        let repo = repo.to_indexed()?;
        failing.store(true, Ordering::SeqCst);
        let result =
            repo.repair_snapshots(&RepairSnapshotsOptions::default(), vec![snapshot], false);

        assert_eq!(result.is_ok(), pack == Pack::Lost, "{result:?}");
        assert_eq!(configs.load(Ordering::SeqCst), 1);
        let snapshots = files.list(FileType::Snapshot)?;
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0] == *original, pack != Pack::Lost);
        Ok(())
    }
}
