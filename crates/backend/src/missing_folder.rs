//! Tells a repository without a snapshots or a data folder from one where that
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

/// The option that makes a local or a Dropbox backend fail the listing of
/// the packs where their folder is missing, as [`REQUIRE_SNAPSHOTS_FOLDER`]
/// does for the snapshots.
///
/// It is for a command that drops from the index what no pack holds: a data
/// folder that was moved away would make it drop everything.
pub const REQUIRE_DATA_FOLDER: &str = "require-data-folder";

/// The repository has no snapshots folder, so its listing would say nothing
/// about the snapshots.
///
/// A backend built with [`REQUIRE_SNAPSHOTS_FOLDER`] puts it in the source
/// chain of the error the listing ends with.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("the repository has no `{}` folder", FileType::Snapshot.dirname())]
#[non_exhaustive]
pub struct SnapshotsFolderMissing;

/// The repository has no data folder, so its listing would say nothing about
/// the packs.
///
/// A backend built with [`REQUIRE_DATA_FOLDER`] puts it in the source chain
/// of the error the listing ends with.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("the repository has no `{}` folder", FileType::Pack.dirname())]
#[non_exhaustive]
pub struct DataFolderMissing;

/// The folders whose listing fails where they are missing.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RequiredFolders {
    snapshots: bool,
    data: bool,
}

impl RequiredFolders {
    /// Takes `option` with its `value`, or returns `false` where it requires
    /// no folder.
    pub(crate) fn set(&mut self, option: &str, value: &str) -> bool {
        let folder = match option {
            REQUIRE_SNAPSHOTS_FOLDER => &mut self.snapshots,
            REQUIRE_DATA_FOLDER => &mut self.data,
            _ => return false,
        };
        *folder = value == "true";
        true
    }

    /// The folders `options` require.
    #[cfg(feature = "opendal-dropbox")]
    pub(crate) fn of(options: &BTreeMap<String, String>) -> Self {
        let mut required = Self::default();
        for (option, value) in options {
            _ = required.set(option, value);
        }
        required
    }

    /// Whether the folder of `tpe` is required.
    pub(crate) const fn has(self, tpe: FileType) -> bool {
        match tpe {
            FileType::Snapshot => self.snapshots,
            FileType::Pack => self.data,
            _ => false,
        }
    }
}
