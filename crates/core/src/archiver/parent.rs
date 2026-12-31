use std::{
    cmp::Ordering,
    ffi::{OsStr, OsString},
    time::Duration,
};

use jiff::Timestamp;
use log::warn;

use crate::{
    archiver::{TreeStackEmptyError, tree::TreeType},
    backend::{decrypt::DecryptReadBackend, node::Node},
    blob::tree::{Tree, TreeId},
    index::ReadGlobalIndex,
};

/// The `ItemWithParent` is a `TreeType` wrapping the result of a parent search and a type `O`.
///
/// # Type Parameters
///
/// * `O` - The type of the `TreeType`.
pub(crate) type ItemWithParent<O> = TreeType<(O, ParentResult<()>), ParentResult<TreeId>>;

/// How far a file's time may lie from the moment it changed: the coarsest file time, FAT32's.
const COARSE_TIME: Duration = Duration::from_secs(2);

/// When the backup that saved a parent snapshot ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ParentRun {
    /// When it began.
    pub(crate) start: Timestamp,
    /// When it had read its last file, or `None` if that is not known.
    pub(crate) end: Option<Timestamp>,
}

impl ParentRun {
    /// Whether a file changed last at `changed` did so before the backup began.
    fn began_after(&self, changed: Timestamp) -> bool {
        changed
            .checked_add(COARSE_TIME)
            .is_ok_and(|changed| changed <= self.start)
    }

    /// Whether a time a file has is none it can have got while the backup ran, as it lies after
    /// the end.
    ///
    /// A clock set back meanwhile can end the backup before it began, by what it says. Such an end
    /// bounds nothing, as an unknown one.
    fn ended_before(&self, time: Timestamp) -> bool {
        self.end
            .filter(|end| *end >= self.start)
            .and_then(|end| end.checked_add(COARSE_TIME).ok())
            .is_some_and(|end| end < time)
    }
}

/// A tree of a parent snapshot.
#[derive(Debug)]
struct ParentTree {
    /// The tree.
    tree: Tree,
    /// How far its nodes are compared.
    idx: usize,
    /// When the backup that saved the snapshot ran.
    run: ParentRun,
}

/// The `Parent` is responsible for finding the parent tree of a given tree.
#[derive(Debug)]
pub struct Parent {
    /// The tree id of the parent tree.
    tree_ids: Vec<TreeId>,
    /// The parent tree.
    trees: Vec<ParentTree>,
    /// The stack of parent trees.
    stack: Vec<Vec<ParentTree>>,
    /// Ignore ctime when comparing nodes.
    ignore_ctime: bool,
    /// Ignore inode number when comparing nodes.
    ignore_inode: bool,
}

/// The result of a parent search.
///
/// # Type Parameters
///
/// * `T` - The type of the matched parent.
#[derive(Clone, Debug)]
pub(crate) enum ParentResult<T> {
    /// The parent was found and matches.
    Matched(T),
    /// The parent was not found.
    NotFound,
    /// The parent was found but doesn't match.
    NotMatched,
}

impl<T> ParentResult<T> {
    /// Maps a `ParentResult<T>` to a `ParentResult<R>` by applying a function to a contained value.
    ///
    /// # Type Parameters
    ///
    /// * `R` - The type of the returned `ParentResult`.
    ///
    /// # Arguments
    ///
    /// * `f` - The function to apply.
    ///
    /// # Returns
    ///
    /// A `ParentResult<R>` with the result of the function for each `ParentResult<T>`.
    fn map<R>(self, f: impl FnOnce(T) -> R) -> ParentResult<R> {
        match self {
            Self::Matched(t) => ParentResult::Matched(f(t)),
            Self::NotFound => ParentResult::NotFound,
            Self::NotMatched => ParentResult::NotMatched,
        }
    }
}

/// Whether equal times prove a file unchanged since the parent's backup, which ran at `run`, read
/// it.
///
/// Some file systems keep times in whole seconds, HFS+ in one and FAT32 in two. A file changed
/// right after it was read can then still have the times it was read with. One with a fraction
/// of a second in a time is on another file system, whose times tell the two apart.
///
/// Such a change came while that backup ran, so the file has a time from then: one before its
/// start or after its end proves the file unchanged. A later change has a later time than the one
/// the file was read with, but for a file dated ahead that is changed at just that second.
///
/// The change time says it, as a program can set the modification time to any other. Without a
/// change time that one has to. Where the change time is not compared (`ignore_ctime`), one after
/// the end says only that something changed later, such as the permissions, and a change of the
/// content while the backup ran can lie before it. Every time has to lie after the end then.
///
/// All these times are the file's own Mac's while one Mac makes the backups: a clock that was wrong
/// then was so for all. Where another computer's clock dates the files, as on a network volume,
/// or made the parent, the difference between the two clocks adds to the 2 seconds or takes from
/// them. So does a clock set back while the parent's backup ran, for what changed before that.
fn proves_unchanged(node: &Node, run: ParentRun, ignore_ctime: bool) -> bool {
    let times = [node.meta.ctime, node.meta.mtime];
    if times
        .iter()
        .flatten()
        .any(|time| time.subsec_nanosecond() != 0)
    {
        return true;
    }
    let mut known = times.into_iter().flatten();
    let Some(changed) = known.next() else {
        return false;
    };
    run.began_after(changed)
        || run.ended_before(changed) && (!ignore_ctime || known.all(|time| run.ended_before(time)))
}

impl Parent {
    /// Creates a new `Parent`.
    ///
    /// # Type Parameters
    ///
    /// * `BE` - The type of the backend.
    ///
    /// # Arguments
    ///
    /// * `be` - The backend to read from.
    /// * `tree_id` - The tree id of each parent tree, and when the backup that saved it ran.
    /// * `ignore_ctime` - Ignore ctime when comparing nodes.
    /// * `ignore_inode` - Ignore inode number when comparing nodes.
    pub(crate) fn new(
        be: &impl DecryptReadBackend,
        index: &impl ReadGlobalIndex,
        tree_id: impl IntoIterator<Item = (TreeId, ParentRun)>,
        ignore_ctime: bool,
        ignore_inode: bool,
    ) -> Self {
        // if tree_id is given, try to load tree from backend.
        let (trees, tree_ids) = tree_id
            .into_iter()
            .filter_map(
                |(tree_id, run)| match Tree::from_backend(be, index, tree_id) {
                    Ok(tree) => Some((ParentTree { tree, idx: 0, run }, tree_id)),
                    Err(err) => {
                        warn!(
                            "ignoring error when loading parent tree {tree_id:?}: {}",
                            err.display_log()
                        );
                        None
                    }
                },
            )
            .unzip();

        Self {
            tree_ids,
            trees,
            stack: Vec::new(),
            ignore_ctime,
            ignore_inode,
        }
    }

    /// Returns the parent node with the given name.
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the parent node.
    ///
    /// # Returns
    ///
    /// The parent node with the given name and when its backup ran, or `None` if the parent node
    /// is not found.
    fn p_node(&mut self, name: &OsStr) -> impl Iterator<Item = (&Node, ParentRun)> {
        self.trees
            .iter_mut()
            .filter_map(|ParentTree { tree, idx, run }| {
                let p_nodes = &tree.nodes;
                loop {
                    match p_nodes.get(*idx) {
                        None => break None,
                        Some(p_node) => match (*p_node.name()).cmp(name) {
                            Ordering::Less => *idx += 1,
                            Ordering::Equal => {
                                break Some((p_node, *run));
                            }
                            Ordering::Greater => {
                                break None;
                            }
                        },
                    }
                }
            })
    }

    /// Returns whether the given node is the parent of the given tree.
    ///
    /// # Arguments
    ///
    /// * `node` - The node to check.
    /// * `name` - The name of the tree.
    ///
    /// # Returns
    ///
    /// Whether the given node is the parent of the given tree.
    ///
    /// # Note
    ///
    /// TODO: This function does not check whether the given node is a directory.
    fn is_parent(&mut self, node: &Node, name: &OsStr) -> ParentResult<&Node> {
        // use new variables as the mutable borrow is used later
        let ignore_ctime = self.ignore_ctime;
        let ignore_inode = self.ignore_inode;

        let mut p_node = self.p_node(name).peekable();
        if p_node.peek().is_none() {
            return ParentResult::NotFound;
        }

        p_node
            .find(|(p_node, run)| {
                let p_meta = &p_node.meta;
                let meta = &node.meta;

                // An unknown time does not prove a file unchanged. A directory is compared by its
                // tree's id as well, and those above a source have no time at all.
                let match_modified =
                    p_meta.mtime == meta.mtime && (meta.mtime.is_some() || node.is_dir());
                // Neither has one where the options say to store none.
                let match_ctime = ignore_ctime || p_meta.ctime == meta.ctime;
                let match_inode = ignore_inode
                    || p_meta.inode == 0
                    || meta.inode == 0
                    || p_meta.inode == meta.inode;

                p_node.node_type == node.node_type
                    && p_meta.size == meta.size
                    && match_modified
                    && match_ctime
                    && match_inode
                    && (!node.is_file() || proves_unchanged(node, *run, ignore_ctime))
            })
            .map(|(p_node, _)| p_node)
            .map_or(ParentResult::NotMatched, ParentResult::Matched)
    }

    // TODO: add documentation!
    ///
    /// # Type Parameters
    ///
    /// * `BE` - The type of the backend.
    ///
    /// # Arguments
    ///
    /// * `be` - The backend to read from.
    /// * `name` - The name of the parent node.
    fn set_dir(
        &mut self,
        be: &impl DecryptReadBackend,
        index: &impl ReadGlobalIndex,
        name: &OsStr,
    ) {
        let mut new_ids: Vec<_> = self
            .p_node(name)
            .filter_map(|(p_node, run)| {
                let Some(subtree) = p_node.subtree else {
                    warn!("ignoring parent node {}: is no tree!", p_node.name);
                    return None;
                };
                Some((subtree, run))
            })
            .collect();

        // remove potentially identical trees, keeping the earliest start
        new_ids.sort();
        new_ids.dedup_by_key(|(tree_id, _)| *tree_id);

        let new_tree = new_ids
            .into_iter()
            .filter_map(
                |(tree_id, run)| match Tree::from_backend(be, index, tree_id) {
                    Ok(tree) => Some(ParentTree { tree, idx: 0, run }),
                    Err(err) => {
                        warn!(
                            "ignoring error when loading parent tree {tree_id}: {}",
                            err.display_log()
                        );
                        None
                    }
                },
            )
            .collect();
        let old_tree = std::mem::replace(&mut self.trees, new_tree);
        self.stack.push(old_tree);
    }

    // TODO: add documentation!
    ///
    /// # Errors
    ///
    /// * If the tree stack is empty.
    fn finish_dir(&mut self) -> Result<(), TreeStackEmptyError> {
        let tree = self.stack.pop().ok_or(TreeStackEmptyError)?;
        self.trees = tree;

        Ok(())
    }

    // TODO: add documentation!
    pub(crate) fn tree_id(&self) -> Option<TreeId> {
        self.tree_ids.first().copied()
    }

    // TODO: add documentation!
    ///
    /// # Type Parameters
    ///
    /// * `BE` - The type of the backend.
    /// * `O` - The type of the tree item.
    ///
    /// # Arguments
    ///
    /// * `be` - The backend to read from.
    /// * `item` - The item to process.
    ///
    /// # Errors
    ///
    /// * If the tree stack is empty.
    pub(crate) fn process<O>(
        &mut self,
        be: &impl DecryptReadBackend,
        index: &impl ReadGlobalIndex,
        item: TreeType<O, OsString>,
    ) -> Result<ItemWithParent<O>, TreeStackEmptyError> {
        let result = match item {
            TreeType::NewTree((path, node, tree)) => {
                let parent_result = match self.is_parent(&node, &tree) {
                    // a damaged directory without a subtree has nothing to compare with
                    ParentResult::Matched(p_node) => p_node
                        .subtree
                        .map_or(ParentResult::NotFound, ParentResult::Matched),
                    parent_result => parent_result.map(|_| TreeId::default()),
                };
                self.set_dir(be, index, &tree);
                TreeType::NewTree((path, node, parent_result))
            }
            TreeType::EndTree => {
                self.finish_dir()?;
                TreeType::EndTree
            }
            TreeType::Other((path, mut node, open)) => {
                let parent = self.is_parent(&node, &node.name());
                let parent = match parent {
                    ParentResult::Matched(p_node) => {
                        if p_node.content.iter().flatten().all(|id| index.has_data(id)) {
                            node.content.clone_from(&p_node.content);
                            ParentResult::Matched(())
                        } else {
                            warn!(
                                "missing blobs in index for unchanged file {}; re-reading file",
                                path.display()
                            );
                            ParentResult::NotFound
                        }
                    }
                    parent_result => parent_result.map(|_| ()),
                };
                TreeType::Other((path, node, (open, parent)))
            }
        };
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;
    use rstest::rstest;

    use super::*;
    use crate::backend::node::{Metadata, NodeType};

    fn file_with_inode(inode: u64) -> Node {
        let meta = Metadata {
            inode,
            mtime: Some(Timestamp::UNIX_EPOCH),
            ..Metadata::default()
        };
        Node::new_node(OsStr::new("file"), NodeType::File, meta)
    }

    /// An unknown time, in the parent or now, does not match, unless neither side stores a change
    /// time. Only a directory, whose tree's id is compared too, may have no modification time.
    #[rstest]
    #[case::same(NodeType::File, [Some(1), Some(2)], [Some(1), Some(2)], false, true)]
    #[case::no_mtime(NodeType::File, [None, Some(2)], [None, Some(2)], false, false)]
    #[case::no_mtime_in_parent(NodeType::File, [None, Some(2)], [Some(1), Some(2)], false, false)]
    #[case::no_mtime_now(NodeType::File, [Some(1), Some(2)], [None, Some(2)], false, false)]
    #[case::no_mtime_ignoring_ctime(NodeType::File, [None, None], [None, None], true, false)]
    #[case::no_ctime_in_parent(NodeType::File, [Some(1), None], [Some(1), Some(2)], false, false)]
    #[case::no_ctime_now(NodeType::File, [Some(1), Some(2)], [Some(1), None], false, false)]
    #[case::no_ctime_ignored(NodeType::File, [Some(1), None], [Some(1), Some(2)], true, true)]
    #[case::no_ctime_stored(NodeType::File, [Some(1), None], [Some(1), None], false, true)]
    #[case::dir_without_times(NodeType::Dir, [None, None], [None, None], false, true)]
    #[case::dir_no_mtime_in_parent(NodeType::Dir, [None, None], [Some(1), None], false, false)]
    fn an_unknown_time_does_not_match(
        #[case] node_type: NodeType,
        #[case] parent_times: [Option<i64>; 2],
        #[case] times: [Option<i64>; 2],
        #[case] ignore_ctime: bool,
        #[case] expected_match: bool,
    ) {
        let node = |times: [Option<i64>; 2]| {
            let [mtime, ctime] =
                times.map(|time| time.map(|time| Timestamp::from_second(time).unwrap()));
            let meta = Metadata {
                mtime,
                ctime,
                ..Metadata::default()
            };
            Node::new_node(OsStr::new("entry"), node_type.clone(), meta)
        };
        let parent_tree = Tree {
            nodes: vec![node(parent_times)],
        };
        let mut parent = Parent {
            tree_ids: Vec::new(),
            trees: vec![ParentTree {
                tree: parent_tree,
                idx: 0,
                run: ParentRun {
                    start: Timestamp::from_second(1_000).unwrap(),
                    end: None,
                },
            }],
            stack: Vec::new(),
            ignore_ctime,
            ignore_inode: false,
        };

        let result = parent.is_parent(&node(times), OsStr::new("entry"));

        assert_eq!(matches!(result, ParentResult::Matched(_)), expected_match);
    }

    /// A file whose times are whole seconds is unchanged only if it changed last 2 s or more before
    /// the parent's backup began, here at 100.5 s, or more than 2 s after it ended, here at 200.5 s.
    /// Any time with a fraction proves it, and only a file is read again.
    #[rstest]
    #[case::long_before(NodeType::File, [Some(10_000), Some(50_000)], true)]
    #[case::just_before(NodeType::File, [Some(10_000), Some(99_000)], false)]
    #[case::two_seconds_before(NodeType::File, [Some(10_000), Some(98_000)], true)]
    #[case::meanwhile(NodeType::File, [Some(10_000), Some(150_000)], false)]
    #[case::just_after(NodeType::File, [Some(10_000), Some(202_000)], false)]
    #[case::ahead(NodeType::File, [Some(10_000), Some(203_000)], true)]
    #[case::no_ctime_ahead(NodeType::File, [Some(900_000), None], true)]
    #[case::modification_time_ahead(NodeType::File, [Some(900_000), Some(50_000)], true)]
    #[case::no_ctime(NodeType::File, [Some(50_000), None], true)]
    #[case::no_ctime_just_before(NodeType::File, [Some(99_000), None], false)]
    #[case::fraction(NodeType::File, [Some(99_001), Some(99_002)], true)]
    #[case::fraction_of_the_change_time(NodeType::File, [Some(99_000), Some(99_001)], true)]
    #[case::fraction_of_the_modification_time(NodeType::File, [Some(99_001), Some(99_000)], true)]
    #[case::dir(NodeType::Dir, [Some(99_000), Some(99_000)], true)]
    #[case::fifo(NodeType::Fifo, [Some(99_000), Some(99_000)], true)]
    fn whole_seconds_of_the_parents_run_do_not_match(
        #[case] node_type: NodeType,
        #[case] times: [Option<i64>; 2],
        #[case] expected_match: bool,
    ) {
        let [mtime, ctime] =
            times.map(|time| time.map(|time| Timestamp::from_millisecond(time).unwrap()));
        let meta = Metadata {
            mtime,
            ctime,
            ..Metadata::default()
        };
        let node = Node::new_node(OsStr::new("entry"), node_type, meta);
        let at = |time| Timestamp::from_millisecond(time).unwrap();
        let run = ParentRun {
            start: at(100_500),
            end: Some(at(200_500)),
        };
        let mut parent = Parent {
            tree_ids: Vec::new(),
            trees: vec![ParentTree {
                tree: Tree {
                    nodes: vec![node.clone()],
                },
                idx: 0,
                run,
            }],
            stack: Vec::new(),
            ignore_ctime: false,
            ignore_inode: false,
        };

        let result = parent.is_parent(&node, OsStr::new("entry"));

        assert_eq!(matches!(result, ParentResult::Matched(_)), expected_match);
    }

    /// Where the change time is ignored, one after the parent's run does not hide that the content
    /// changed during it, here from 100.5 s to 200.5 s.
    #[rstest]
    #[case::content_meanwhile([Some(150), Some(900)], false)]
    #[case::mode_meanwhile([Some(900), Some(150)], false)]
    #[case::both_after([Some(900), Some(901)], true)]
    #[case::both_before([Some(50), Some(51)], true)]
    #[case::ahead_without_a_change_time([Some(900), None], true)]
    fn an_ignored_change_time_after_the_run_proves_nothing(
        #[case] times: [Option<i64>; 2],
        #[case] expected_match: bool,
    ) {
        let [mtime, ctime] =
            times.map(|time| time.map(|time| Timestamp::from_second(time).unwrap()));
        let entry = |ctime| {
            let meta = Metadata {
                mtime,
                ctime,
                ..Metadata::default()
            };
            Node::new_node(OsStr::new("entry"), NodeType::File, meta)
        };
        let at = |time| Timestamp::from_millisecond(time).unwrap();
        // the parent holds another change time
        let nodes = vec![entry(ctime.map(|_| at(50_000)))];
        let mut parent = Parent {
            tree_ids: Vec::new(),
            trees: vec![ParentTree {
                tree: Tree { nodes },
                idx: 0,
                run: ParentRun {
                    start: at(100_500),
                    end: Some(at(200_500)),
                },
            }],
            stack: Vec::new(),
            ignore_ctime: true,
            ignore_inode: false,
        };

        let result = parent.is_parent(&entry(ctime), OsStr::new("entry"));

        assert_eq!(matches!(result, ParentResult::Matched(_)), expected_match);
    }

    /// Without an end, or with one before the start, as after a clock was set back while the
    /// backup ran, no time after the start proves anything.
    #[rstest]
    #[case::before(98, true)]
    #[case::just_before(99, false)]
    #[case::ahead(900, false)]
    fn an_end_that_says_nothing_bounds_nothing(
        #[values(None, Some(40))] end: Option<i64>,
        #[case] changed: i64,
        #[case] expected: bool,
    ) {
        let at = |time| Timestamp::from_second(time).unwrap();
        let run = ParentRun {
            start: at(100),
            end: end.map(at),
        };
        let proven = run.began_after(at(changed)) || run.ended_before(at(changed));
        assert_eq!(proven, expected);
    }

    #[rstest]
    #[case::compared(false, false)]
    #[case::ignored(true, true)]
    fn is_parent_compares_inodes_unless_ignored(
        #[case] ignore_inode: bool,
        #[case] expected_match: bool,
    ) {
        let parent_tree = Tree {
            nodes: vec![file_with_inode(1)],
        };
        let mut parent = Parent {
            tree_ids: Vec::new(),
            trees: vec![ParentTree {
                tree: parent_tree,
                idx: 0,
                run: ParentRun {
                    start: Timestamp::from_second(1_000).unwrap(),
                    end: None,
                },
            }],
            stack: Vec::new(),
            ignore_ctime: false,
            ignore_inode,
        };

        let result = parent.is_parent(&file_with_inode(2), OsStr::new("file"));

        assert_eq!(matches!(result, ParentResult::Matched(_)), expected_match);
    }

    /// A parent directory node without a subtree, matching the current directory in type, size,
    /// mtime, ctime and inode, counts as no parent, as restic's `loadSubtree` does
    /// (rustic-swift #789). The mock backend has no expectations: nothing may be read.
    #[test]
    fn a_parent_dir_node_without_subtree_is_no_parent() {
        use std::sync::Arc;

        use crate::{
            backend::{MockBackend, concurrent::ConcurrencyBackend, decrypt::DecryptBackend},
            crypto::aespoly1305::Key,
            index::{
                GlobalIndex,
                binarysorted::{IndexCollector, IndexType},
            },
        };

        let meta = Metadata {
            inode: 7,
            ..Metadata::default()
        };
        let dir = Node::new_node(OsStr::new("sub"), NodeType::Dir, meta);
        assert!(dir.subtree.is_none());
        let mut parent = Parent {
            tree_ids: Vec::new(),
            trees: vec![ParentTree {
                tree: Tree {
                    nodes: vec![dir.clone()],
                },
                idx: 0,
                run: ParentRun {
                    start: Timestamp::UNIX_EPOCH,
                    end: None,
                },
            }],
            stack: Vec::new(),
            ignore_ctime: false,
            ignore_inode: false,
        };
        let be = DecryptBackend::new(
            Arc::new(ConcurrencyBackend::new_with_default(MockBackend::new())),
            Key::new(),
        );
        let index = GlobalIndex::new_from_index(IndexCollector::new(IndexType::Full).into_index());

        let item: TreeType<(), OsString> =
            TreeType::NewTree(("test/sub".into(), dir, OsString::from("sub")));
        let result = parent.process(&be, &index, item).unwrap();

        assert!(
            matches!(
                result,
                TreeType::NewTree((_, _, ParentResult::NotFound | ParentResult::NotMatched))
            ),
            "{result:?}"
        );
    }
}
