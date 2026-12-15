pub mod mapper;
pub use mapper::LocalSourceSaveOptions;

use std::{
    ffi::OsString,
    fs::File,
    path::{Path, PathBuf},
};

use bytesize::ByteSize;
use derive_setters::Setters;
use ignore::{Walk, WalkBuilder};
use log::warn;
use serde_with::{DisplayFromStr, serde_as};

#[cfg(not(windows))]
use std::num::TryFromIntError;

use crate::{
    Excludes,
    backend::{ReadSource, ReadSourceEntry, ReadSourceOpen},
    error::{ErrorKind, RusticError, RusticResult},
};

/// [`IgnoreErrorKind`] describes the errors that can be returned by a Ignore action in Backends
#[derive(thiserror::Error, Debug, displaydoc::Display)]
pub enum IgnoreErrorKind {
    #[cfg(all(not(windows), not(target_os = "openbsd")))]
    /// Error getting xattrs for `{path:?}`: `{source:?}`
    ErrorXattr {
        path: PathBuf,
        source: std::io::Error,
    },
    /// Error reading link target for `{path:?}`: `{source:?}`
    ErrorLink {
        path: PathBuf,
        source: std::io::Error,
    },
    #[cfg(not(windows))]
    /// Error converting ctime `{ctime}` and `ctime_nsec` `{ctime_nsec}` to Utc Timestamp: `{source:?}`
    CtimeConversionToTimestampFailed {
        ctime: i64,
        ctime_nsec: i64,
        source: TryFromIntError,
    },
    /// Error acquiring metadata for `{name}`: `{source:?}`
    AcquiringMetadataFailed { name: String, source: ignore::Error },
    /// time error
    JiffError(#[from] jiff::Error),
}

pub(crate) type IgnoreResult<T> = Result<T, IgnoreErrorKind>;

/// A [`LocalSource`] is a source from local paths which is used to be read from (i.e. to backup it).
#[derive(Debug)]
pub struct LocalSource {
    /// The walk builder.
    builder: WalkBuilder,
    /// The save options to use.
    save_opts: LocalSourceSaveOptions,
    /// The marker files of `exclude_if_present`.
    exclude_if_present: Vec<String>,
    /// The attribute names of `exclude_if_xattr`.
    exclude_if_xattr: Vec<OsString>,
}

#[serde_as]
#[cfg_attr(feature = "clap", derive(clap::Parser))]
#[cfg_attr(feature = "merge", derive(conflate::Merge))]
#[derive(serde::Deserialize, serde::Serialize, Default, Clone, Debug, Setters)]
#[serde(default, rename_all = "kebab-case", deny_unknown_fields)]
#[setters(into)]
#[non_exhaustive]
/// [`LocalSourceFilterOptions`] allow to filter a local source by various criteria.
pub struct LocalSourceFilterOptions {
    /// Ignore files based on .gitignore files
    #[cfg_attr(feature = "clap", clap(long))]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::bool::overwrite_false))]
    pub git_ignore: bool,

    /// Do not require a git repository to apply git-ignore rule
    #[cfg_attr(feature = "clap", clap(long))]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::bool::overwrite_false))]
    pub no_require_git: bool,

    /// Treat the provided filename like a .gitignore file (can be specified multiple times)
    #[cfg_attr(
        feature = "clap",
        clap(long = "custom-ignorefile", value_name = "FILE")
    )]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::vec::overwrite_empty))]
    pub custom_ignorefiles: Vec<String>,

    /// Exclude contents of directories containing this filename (can be specified multiple times)
    #[cfg_attr(feature = "clap", clap(long, value_name = "FILE"))]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::vec::overwrite_empty))]
    pub exclude_if_present: Vec<String>,

    /// Exclude files/directories having the given extended attribute set (can be specified multiple times)
    #[cfg_attr(feature = "clap", clap(long, value_name = "XATTR"))]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::vec::overwrite_empty))]
    pub exclude_if_xattr: Vec<String>,

    /// Exclude other file systems, don't cross filesystem boundaries and subvolumes
    #[cfg_attr(feature = "clap", clap(long, short = 'x'))]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::bool::overwrite_false))]
    pub one_file_system: bool,

    /// Maximum size of files to be backed up. Larger files will be excluded.
    #[cfg_attr(feature = "clap", clap(long, value_name = "SIZE"))]
    #[serde_as(as = "Option<DisplayFromStr>")]
    #[cfg_attr(feature = "merge", merge(strategy = conflate::option::overwrite_none))]
    pub exclude_larger_than: Option<ByteSize>,
}

impl LocalSource {
    /// Create a local source from [`LocalSourceSaveOptions`], [`LocalSourceFilterOptions`] and backup path(s).
    ///
    /// # Arguments
    ///
    /// * `save_opts` - The [`LocalSourceSaveOptions`] to use.
    /// * `filter_opts` - The [`LocalSourceFilterOptions`] to use.
    /// * `backup_paths` - The backup path(s) to use.
    ///
    /// # Returns
    ///
    /// The created local source.
    ///
    /// # Errors
    ///
    /// * If the a glob pattern could not be added to the override builder.
    /// * If a glob file could not be read.
    #[allow(clippy::too_many_lines)]
    pub fn new(
        save_opts: LocalSourceSaveOptions,
        excludes: &Excludes,
        filter_opts: &LocalSourceFilterOptions,
        backup_paths: &[impl AsRef<Path>],
    ) -> RusticResult<Self> {
        let mut walk_builder = WalkBuilder::new(&backup_paths[0]);

        for path in &backup_paths[1..] {
            _ = walk_builder.add(path);
        }

        let overrides = excludes.as_override()?;

        for file in &filter_opts.custom_ignorefiles {
            _ = walk_builder.add_custom_ignore_filename(file);
        }

        _ = walk_builder
            .follow_links(false)
            .hidden(false)
            .ignore(false)
            .git_ignore(filter_opts.git_ignore)
            .git_exclude(filter_opts.git_ignore)
            .require_git(!filter_opts.no_require_git)
            .sort_by_file_path(Path::cmp)
            .same_file_system(filter_opts.one_file_system)
            .max_filesize(filter_opts.exclude_larger_than.map(|s| s.as_u64()))
            .overrides(overrides);

        let exclude_if_present = filter_opts.exclude_if_present.clone();
        let exclude_if_xattr: Vec<OsString> = filter_opts
            .exclude_if_xattr
            .iter()
            .map(OsString::from)
            .collect();

        if !exclude_if_xattr.is_empty() {
            #[cfg(any(windows, target_os = "openbsd"))]
            warn!("exclude-if-xattr is not supported on this platform");
            #[cfg(not(any(windows, target_os = "openbsd")))]
            if !xattr::SUPPORTED_PLATFORM {
                warn!("exclude-if-xattr is not supported on this platform");
            }
        }

        let mut source = Self {
            builder: walk_builder,
            save_opts,
            exclude_if_present,
            exclude_if_xattr,
        };
        source.set_entry_filter(None);
        Ok(source)
    }
}

impl LocalSource {
    /// Adds `filter` to the walk: an entry it returns `false` for is left
    /// out, and a directory with everything below it, unread. The walk asks
    /// it only about an entry `exclude_if_present` and `exclude_if_xattr`
    /// keep, and never about a backup path itself, which no filter leaves
    /// out. An application uses it to leave out entries by a rule of its
    /// own, and to learn which entries that rule left out. A second call
    /// replaces the filter the first added.
    #[must_use]
    pub fn with_entry_filter(
        mut self,
        filter: impl Fn(&ignore::DirEntry) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.set_entry_filter(Some(Box::new(filter)));
        self
    }

    /// Sets the walk's entry filter: `exclude_if_present`'s and
    /// `exclude_if_xattr`'s, then `extra`, or none when nothing filters.
    fn set_entry_filter(&mut self, extra: Option<EntryFilter>) {
        if self.exclude_if_present.is_empty() && self.exclude_if_xattr.is_empty() && extra.is_none()
        {
            return;
        }
        let exclude_if_present = self.exclude_if_present.clone();
        let exclude_if_xattr = self.exclude_if_xattr.clone();
        _ = self.builder.filter_entry(move |entry| {
            kept(entry, &exclude_if_present, &exclude_if_xattr)
                && extra.as_ref().is_none_or(|extra| extra(entry))
        });
    }
}

/// An application's own entry filter, see [`LocalSource::with_entry_filter`].
type EntryFilter = Box<dyn Fn(&ignore::DirEntry) -> bool + Send + Sync>;

/// Whether `entry` is kept by `exclude_if_present`, which leaves out a
/// directory holding one of its marker files, and by `exclude_if_xattr`,
/// which leaves out an entry carrying one of its attributes.
fn kept(
    entry: &ignore::DirEntry,
    exclude_if_present: &[String],
    exclude_if_xattr: &[OsString],
) -> bool {
    // exclude-if-present: skip directories containing a marker file
    if !exclude_if_present.is_empty()
        && let Some(tpe) = entry.file_type()
        && tpe.is_dir()
        && exclude_if_present
            .iter()
            .any(|file| entry.path().join(file).exists())
    {
        return false;
    }

    // exclude-if-xattr: skip entries that have a matching xattr
    #[cfg(not(any(windows, target_os = "openbsd")))]
    if xattr::SUPPORTED_PLATFORM && !exclude_if_xattr.is_empty() {
        match xattr::list(entry.path()) {
            Ok(mut attrs) => {
                if attrs.any(|attr| exclude_if_xattr.contains(&attr)) {
                    return false;
                }
            }
            Err(err) => {
                warn!(
                    "Error reading xattrs for {}, not excluding: {err}",
                    entry.path().display()
                );
            }
        }
    }
    #[cfg(any(windows, target_os = "openbsd"))]
    let _ = exclude_if_xattr;

    true
}

#[derive(Debug)]
/// Describes an open file from the local backend.
pub struct OpenFile(PathBuf);

impl ReadSourceOpen for OpenFile {
    type Reader = File;

    /// Open the file from the local backend.
    ///
    /// # Returns
    ///
    /// The read handle to the file from the local backend.
    ///
    /// # Errors
    ///
    /// * If the file could not be opened.
    fn open(self) -> RusticResult<Self::Reader> {
        let path = self.0;
        File::open(&path).map_err(|err| {
            RusticError::with_source(
                ErrorKind::InputOutput,
                "Failed to open file at `{path}`. Please make sure the file exists and is accessible.",
                err,
            )
            .attach_context("path", path.display().to_string())
        })
    }
}

impl ReadSource for LocalSource {
    type Open = OpenFile;
    type Iter = LocalSourceWalker;

    /// Get the size of the local source.
    ///
    /// # Returns
    ///
    /// The size of the local source or `None` if the size could not be determined.
    ///
    /// # Errors
    ///
    /// * If the size could not be determined.
    fn size(&self) -> RusticResult<Option<u64>> {
        let mut size = 0;
        for entry in self.builder.build() {
            if let Err(err) = entry.and_then(|e| e.metadata()).map(|m| {
                size += if m.is_dir() { 0 } else { m.len() };
            }) {
                warn!("ignoring error {err}");
            }
        }
        Ok(Some(size))
    }

    /// Iterate over the entries of the local source.
    ///
    /// # Returns
    ///
    /// An iterator over the entries of the local source.
    fn entries(&self) -> Self::Iter {
        LocalSourceWalker {
            walker: self.builder.build(),
            save_opts: self.save_opts,
        }
    }
}

/// The name of a listed entry's type, as the `file_type` context of an error
/// mapping the entry: `dir`, `file`, `symlink` or `other`.
fn listed_file_type(file_type: std::fs::FileType) -> &'static str {
    if file_type.is_dir() {
        "dir"
    } else if file_type.is_file() {
        "file"
    } else if file_type.is_symlink() {
        "symlink"
    } else {
        "other"
    }
}

fn ignore_error_path(err: &ignore::Error) -> Option<String> {
    match err {
        ignore::Error::WithPath { path, .. } => Some(path.display().to_string()),
        ignore::Error::WithDepth { err, .. } | ignore::Error::WithLineNumber { err, .. } => {
            ignore_error_path(err)
        }
        ignore::Error::Loop { child, .. } => Some(child.display().to_string()),
        _ => None,
    }
}

// Walk doesn't implement Debug
#[allow(missing_debug_implementations)]
pub struct LocalSourceWalker {
    /// The walk iterator.
    walker: Walk,
    /// The save options to use.
    save_opts: LocalSourceSaveOptions,
}

impl Iterator for LocalSourceWalker {
    type Item = RusticResult<ReadSourceEntry<OpenFile>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.walker.next() {
            // ignore root dir, i.e. an entry with depth 0 of type dir
            Some(Ok(entry)) if entry.depth() == 0 && entry.file_type().unwrap().is_dir() => {
                self.walker.next()
            }
            item => item,
        }
        .map(|e| {
            let entry = e.map_err(|err| {
                let path = ignore_error_path(&err);
                let rustic_err = if path.is_some() {
                    RusticError::with_source(
                        ErrorKind::InputOutput,
                        "Failed to read source path `{path}`.",
                        err,
                    )
                } else {
                    RusticError::with_source(
                        ErrorKind::InputOutput,
                        "Failed to read source path.",
                        err,
                    )
                };
                match path {
                    Some(path) => rustic_err.attach_context("path", path),
                    None => rustic_err,
                }
            })?;
            let path = entry.path().display().to_string();
            // The type its parent's listing gave, which outlives an entry
            // removed before its metadata was read.
            let file_type = entry.file_type();
            self.save_opts.map_entry(entry).map_err(|err| {
                let mut err = RusticError::with_source(
                    ErrorKind::InputOutput,
                    "Failed to map directory entry `{path}` to a backup source entry.",
                    err,
                )
                .attach_context("path", path);
                if let Some(file_type) = file_type {
                    err = err.attach_context("file_type", listed_file_type(file_type));
                }
                err
            })
        })
    }
}

// On Windows a listing carries each entry's metadata, so an entry removed after
// its listing still maps, and there is no error to name its type.
#[cfg(all(test, not(windows)))]
mod tests {
    use super::*;

    /// The paths `source`'s walk yields.
    fn walked(source: &LocalSource) -> Vec<PathBuf> {
        source.entries().map(|entry| entry.unwrap().path).collect()
    }

    #[test]
    fn an_entry_filter_leaves_out_a_folder_unread() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"a").unwrap();
        let folder = dir.path().join("b");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(folder.join("inside"), b"inside").unwrap();
        std::fs::write(dir.path().join("c"), b"c").unwrap();
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let source = LocalSource::new(
            LocalSourceSaveOptions::default(),
            &Excludes::default(),
            &LocalSourceFilterOptions::default(),
            &[dir.path()],
        )
        .unwrap()
        .with_entry_filter({
            let asked = asked.clone();
            let folder = folder.clone();
            move |entry| {
                asked.lock().unwrap().push(entry.path().to_path_buf());
                entry.path() != folder
            }
        });

        let walked = walked(&source);

        assert!(
            !walked.iter().any(|path| path.starts_with(&folder)),
            "{walked:?}"
        );
        assert!(
            walked.contains(&dir.path().join("a")) && walked.contains(&dir.path().join("c")),
            "{walked:?}"
        );
        let asked = asked.lock().unwrap();
        assert_eq!(
            *asked,
            [dir.path().join("a"), folder, dir.path().join("c")],
            "asked about each entry below the backup path, and nothing inside the folder it left out"
        );
    }

    #[cfg(not(any(windows, target_os = "openbsd")))]
    #[test]
    fn an_entry_filter_is_asked_only_about_what_exclude_if_xattr_keeps() {
        let dir = tempfile::tempdir().unwrap();
        let (marked, kept) = (dir.path().join("marked"), dir.path().join("kept"));
        std::fs::write(&marked, b"marked").unwrap();
        std::fs::write(&kept, b"kept").unwrap();
        xattr::set(&marked, "user.rustic.skip", b"1").unwrap();
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let source = LocalSource::new(
            LocalSourceSaveOptions::default(),
            &Excludes::default(),
            &LocalSourceFilterOptions::default()
                .exclude_if_xattr(vec!["user.rustic.skip".to_string()]),
            &[dir.path()],
        )
        .unwrap()
        .with_entry_filter({
            let asked = asked.clone();
            move |entry| {
                asked.lock().unwrap().push(entry.path().to_path_buf());
                true
            }
        });

        let walked = walked(&source);

        assert!(
            !walked.contains(&marked) && walked.contains(&kept),
            "{walked:?}"
        );
        assert_eq!(*asked.lock().unwrap(), [kept]);
    }

    #[test]
    fn an_entry_removed_after_its_listing_names_its_listed_type() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"a").unwrap();
        let folder = dir.path().join("b");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(folder.join("inside"), b"inside").unwrap();
        let source = LocalSource::new(
            LocalSourceSaveOptions::default(),
            &Excludes::default(),
            &LocalSourceFilterOptions::default(),
            &[dir.path()],
        )
        .unwrap();
        let mut errors = Vec::new();
        for entry in source.entries() {
            match entry {
                // The walk sorts, so it lists `b` with `a` and maps it next.
                Ok(entry) if entry.path.ends_with("a") => std::fs::remove_dir_all(&folder).unwrap(),
                Ok(_) => {}
                Err(err) => errors.push(err),
            }
        }
        // The first error is the mapping's; the walk then fails to enter `b`.
        let mapping = errors.first().expect("the removed folder fails to map");
        assert_eq!(
            mapping.context_value("file_type"),
            Some("dir"),
            "{errors:?}"
        );
    }
}
