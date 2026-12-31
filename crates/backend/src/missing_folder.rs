//! Tells a repository without a snapshots folder from one whose snapshots
//! folder is empty, as a typed error in the source chain.

#[cfg(feature = "opendal-dropbox")]
use std::collections::BTreeMap;

use rustic_core::FileType;
use thiserror::Error;

/// The option that makes a local or a Dropbox backend fail the listing of
/// the snapshots where their folder is missing.
///
/// Its value is `true`; without it a missing folder has no files, as in every
/// other folder's listing. It is for a command that removes what no snapshot
/// needs: a snapshots folder that was moved away would make it remove
/// everything. A backend that cannot tell, such as one on S3, which has no
/// folders, ignores it.
pub const REQUIRE_SNAPSHOTS_FOLDER: &str = "require-snapshots-folder";

/// The repository has no snapshots folder, so its listing would say nothing
/// about the snapshots.
///
/// A backend built with [`REQUIRE_SNAPSHOTS_FOLDER`] puts it in the source
/// chain of the error the listing ends with.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("the repository has no `{}` folder", FileType::Snapshot.dirname())]
#[non_exhaustive]
pub struct SnapshotsFolderMissing;

/// Whether `value`, that of [`REQUIRE_SNAPSHOTS_FOLDER`], sets it.
pub(crate) fn is_set(value: &str) -> bool {
    value == "true"
}

/// Whether `options` set [`REQUIRE_SNAPSHOTS_FOLDER`].
#[cfg(feature = "opendal-dropbox")]
pub(crate) fn is_required(options: &BTreeMap<String, String>) -> bool {
    options
        .get(REQUIRE_SNAPSHOTS_FOLDER)
        .is_some_and(|value| is_set(value))
}
