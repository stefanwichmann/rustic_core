/// `OpenDAL` backend for rustic.
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    str::FromStr,
    sync::{Arc, OnceLock},
    vec::IntoIter,
};

use bytes::Bytes;
use bytesize::ByteSize;
use log::{error, trace, warn};
use opendal::{
    Entry, HttpTransporter, Metadata, OperationContext,
    blocking::{Operator, StdReader},
    layers::{ConcurrentLimitLayer, LoggingLayer, RetryEvent, RetryInterceptor, RetryLayer},
    options::{ListOptions, ReadOptions},
};
use opendal_http_transport_reqwest::ReqwestTransport;
use rayon::prelude::{IntoParallelIterator, ParallelIterator};
use tokio::runtime::Runtime;
use typed_path::UnixPathBuf;

use rustic_core::{
    ALL_FILE_TYPES, BytesList, ErrorKind, Excludes, FileType, Id, ReadBackend, ReadSource,
    ReadSourceEntry, ReadSourceOpen, RusticError, RusticResult, WriteBackend,
    repofile::{Node, NodeType},
};

use crate::{
    clock_skewed::ClockCheckedTransport,
    reqwest::{build_client, reqwest_client_builder},
    server_time::ServerClock,
    wrong_region::{Addressed, RegionCheckedTransport},
};
#[cfg(feature = "opendal-dropbox")]
use crate::{
    clock_skewed::ClockNotingTransport,
    dropbox::{DropboxSession, SignedTransport},
    missing_folder::RequiredFolders,
};

mod constants {
    /// Default number of retries
    pub(super) const DEFAULT_RETRY: usize = 5;
}

/// `OpenDALBackend` contains a wrapper around an blocking operator of the `OpenDAL` library.
#[derive(Clone, Debug)]
pub struct OpenDALBackend {
    operator: Operator,
}

/// The scheme a repository path names: what is before its first `:`.
fn scheme_of(path: &str) -> &str {
    path.split(':').next().unwrap_or(path)
}

/// The client `options` describe, as `OpenDAL`'s HTTP transport.
fn reqwest_transport(options: &BTreeMap<String, String>) -> RusticResult<ReqwestTransport> {
    // A signed request is never redirected: the signature covers the host,
    // and reqwest drops `Authorization` on another host but not a session
    // token in `x-amz-security-token`.
    let client =
        build_client(reqwest_client_builder(options)?.redirect(reqwest::redirect::Policy::none()))?;
    Ok(ReqwestTransport::new(client))
}

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    })
}

/// Log `OpenDAL` retries as a single line using `Display`, not `Debug`.
///
/// `OpenDAL`'s default interceptor formats the error with `{:?}`, which dumps
/// the full context/source tree across many lines and fights progress/TUI
/// output.
#[derive(Clone, Copy, Debug)]
struct CompactRetryInterceptor;

impl RetryInterceptor for CompactRetryInterceptor {
    fn intercept(&self, event: RetryEvent<'_>) {
        warn!(
            "Error {err} at {duration:?}, retrying {op:?} (attempt {attempt})",
            err = event.err,
            duration = event.retry_after,
            op = event.op,
            attempt = event.attempt,
        );
    }
}

/// Throttling parameters
///
/// Note: Throttle implements [`FromStr`] to read it from something like "10kiB,10MB"
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Throttle {
    bandwidth: u32,
    burst: u32,
}

impl FromStr for Throttle {
    type Err = Box<RusticError>;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut values = s
            .split(',')
            .map(|s| {
                ByteSize::from_str(s.trim()).map_err(|err| {
                    RusticError::with_source(
                        ErrorKind::InvalidInput,
                        "Parsing ByteSize from throttle string `{string}` failed",
                        err,
                    )
                    .attach_context("string", s)
                })
            })
            .map(|b| -> RusticResult<u32> {
                let bytesize = b?.as_u64();
                bytesize.try_into().map_err(|err| {
                    RusticError::with_source(
                        ErrorKind::Internal,
                        "Converting ByteSize `{bytesize}` to u32 failed",
                        err,
                    )
                    .attach_context("bytesize", bytesize.to_string())
                })
            });

        let bandwidth = values
            .next()
            .transpose()?
            .ok_or_else(|| RusticError::new(ErrorKind::MissingInput, "No bandwidth given."))?;

        let burst = values
            .next()
            .transpose()?
            .ok_or_else(|| RusticError::new(ErrorKind::MissingInput, "No burst given."))?;

        Ok(Self { bandwidth, burst })
    }
}

impl OpenDALBackend {
    /// Create a new openDAL backend.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the `OpenDAL` backend.
    /// * `options` - Additional options for the `OpenDAL` backend.
    ///
    /// # Errors
    ///
    /// * If the path is not a valid `OpenDAL` path.
    ///
    /// # Returns
    ///
    /// A new `OpenDAL` backend.
    pub fn new(path: impl AsRef<str>, options: BTreeMap<String, String>) -> RusticResult<Self> {
        Self::with_server_clock(path, options, ServerClock::new())
    }

    /// Create a new openDAL backend that notes an S3 service's time on
    /// `clock`. Another service's time is not noted.
    ///
    /// # Arguments
    ///
    /// * `path` - The path to the `OpenDAL` backend.
    /// * `options` - Additional options for the `OpenDAL` backend.
    /// * `clock` - Where the time each answer gives is noted.
    ///
    /// # Errors
    ///
    /// * If the path is not a valid `OpenDAL` path.
    pub fn with_server_clock(
        path: impl AsRef<str>,
        options: BTreeMap<String, String>,
        clock: Arc<ServerClock>,
    ) -> RusticResult<Self> {
        let path = path.as_ref();
        let transport = reqwest_transport(&options)?;
        let http_transport = if scheme_of(path) == "s3" {
            HttpTransporter::new(RegionCheckedTransport {
                inner: ClockCheckedTransport {
                    inner: transport,
                    clock,
                },
                addressed: Addressed {
                    bucket: options.get("bucket").cloned().unwrap_or_default(),
                    virtual_host_style: options
                        .get("enable_virtual_host_style")
                        .is_some_and(|value| value == "true"),
                },
            })
        } else {
            HttpTransporter::new(transport)
        };
        Self::with_http_transport(path, options, http_transport)
    }

    /// Create a new openDAL backend on Dropbox, whose requests `session`
    /// signs.
    ///
    /// # Arguments
    ///
    /// * `session` - The sign-in, which backends of one account may share.
    /// * `options` - Additional options, as for [`OpenDALBackend::new`]; of
    ///   Dropbox's own only `root` is read. `require-snapshots-folder` set
    ///   to `true` fails the listing of the snapshots where their folder is
    ///   missing, see
    ///   [`REQUIRE_SNAPSHOTS_FOLDER`](crate::missing_folder::REQUIRE_SNAPSHOTS_FOLDER),
    ///   and `require-data-folder` does so for the packs.
    ///
    /// # Errors
    ///
    /// * If an option's value cannot be parsed or the client cannot be built.
    #[cfg(feature = "opendal-dropbox")]
    pub fn dropbox(
        session: Arc<DropboxSession>,
        options: BTreeMap<String, String>,
    ) -> RusticResult<Self> {
        let transport = reqwest_transport(&options)?;
        Self::dropbox_over(transport, session, options)
    }

    /// Create a new openDAL backend on Dropbox as [`OpenDALBackend::dropbox`]
    /// does, which notes Dropbox's time on `clock` from each answer that
    /// gives it.
    ///
    /// # Arguments
    ///
    /// * `session` - The sign-in, which backends of one account may share.
    /// * `options` - Additional options, as for [`OpenDALBackend::dropbox`].
    /// * `clock` - Where the time each answer gives is noted.
    ///
    /// # Errors
    ///
    /// * If an option's value cannot be parsed or the client cannot be built.
    #[cfg(feature = "opendal-dropbox")]
    pub fn dropbox_with_server_clock(
        session: Arc<DropboxSession>,
        options: BTreeMap<String, String>,
        clock: Arc<ServerClock>,
    ) -> RusticResult<Self> {
        let inner = reqwest_transport(&options)?;
        Self::dropbox_over(ClockNotingTransport { inner, clock }, session, options)
    }

    /// The Dropbox backend over any HTTP transport.
    #[cfg(feature = "opendal-dropbox")]
    fn dropbox_over(
        transport: impl opendal::HttpTransport,
        session: Arc<DropboxSession>,
        mut options: BTreeMap<String, String>,
    ) -> RusticResult<Self> {
        for option in ["refresh_token", "client_id", "client_secret"] {
            _ = options.remove(option);
        }
        // `OpenDAL` requires a token, which the transport replaces.
        _ = options.insert("access_token".to_string(), "set-by-the-session".to_string());
        let required = RequiredFolders::of(&options);
        let transport = HttpTransporter::new(SignedTransport::new(transport, session, required));
        Self::with_http_transport("dropbox", options, transport)
    }

    fn with_http_transport(
        path: &str,
        options: BTreeMap<String, String>,
        http_transport: HttpTransporter,
    ) -> RusticResult<Self> {
        let max_retries = match options.get("retry").map(String::as_str) {
            Some("false" | "off") => 0,
            None | Some("default") => constants::DEFAULT_RETRY,
            Some(value) => usize::from_str(value).map_err(|err| {
                RusticError::with_source(
                    ErrorKind::InvalidInput,
                    "Parsing retry value `{value}` failed, the value must be a valid integer.",
                    err,
                )
                .attach_context("value", value.to_string())
            })?,
        };
        let connections = options
            .get("connections")
            .map(|c| {
                usize::from_str(c).map_err(|err| {
                    RusticError::with_source(
                        ErrorKind::InvalidInput,
                        "Parsing connections value `{value}` failed, the value must be a valid integer.",
                        err,
                    )
                    .attach_context("value", c)
                })
            })
            .transpose()?;

        let throttle = options
            .get("throttle")
            .map(|t| Throttle::from_str(t))
            .transpose()?;

        let scheme = scheme_of(path);
        let operation_context = OperationContext::new().with_http_transport(http_transport);

        let mut operator = opendal::Operator::via_iter(scheme, options)
            .map_err(|err| {
                RusticError::with_source(
                    ErrorKind::Backend,
                    "Creating Operator from path `{path}` failed. Please check the given schema and options.",
                    err,
                )
                .attach_context("path", path.to_string())
                .attach_context("schema", scheme.to_string())
            })?.with_context(operation_context)
            .layer(
                RetryLayer::new()
                    .with_max_times(max_retries)
                    .with_jitter()
                    .with_notify(CompactRetryInterceptor),
            );

        if let Some(Throttle { bandwidth, burst }) = throttle {
            #[cfg(feature = "opendal-throttle")]
            {
                operator = operator.layer(opendal::layers::ThrottleLayer::new(bandwidth, burst));
            }
            #[cfg(not(feature = "opendal-throttle"))]
            return Err(RusticError::new(
                ErrorKind::Unsupported,
                "The option `throttle` ({bandwidth}, {burst}) needs the feature `opendal-throttle`.",
            )
            .attach_context("bandwidth", bandwidth.to_string())
            .attach_context("burst", burst.to_string()));
        }

        if let Some(connections) = connections {
            operator = operator.layer(ConcurrentLimitLayer::new(connections));
        }

        let _guard = runtime().enter();
        let operator = Operator::new(operator.layer(LoggingLayer::default())).map_err(|err| {
            RusticError::with_source(
                ErrorKind::Backend,
                "Creating blocking Operator from path `{path}` failed.",
                err,
            )
            .attach_context("path", path.to_string())
        })?;

        Ok(Self { operator })
    }

    /// Return a path for the given file type and id.
    ///
    /// # Arguments
    ///
    /// * `tpe` - The type of the file.
    /// * `id` - The id of the file.
    ///
    /// # Returns
    ///
    /// The path for the given file type and id.
    // Let's keep this for now, as it's being used in the trait implementations.
    #[allow(clippy::unused_self)]
    fn path(&self, tpe: FileType, id: &Id) -> String {
        let hex_id = id.to_hex();
        match tpe {
            FileType::Config => UnixPathBuf::from("config"),
            FileType::Pack => UnixPathBuf::from("data")
                .join(&hex_id[0..2])
                .join(&hex_id[..]),
            _ => UnixPathBuf::from(tpe.dirname()).join(&hex_id[..]),
        }
        .to_string()
    }

    /// Turn this `OpenDALBackend into a ReadSource`
    ///
    /// # Arguments
    /// * `excludes` - The exclude patterns to apply
    ///
    /// # Errors
    /// If listing fails or exclude patterns cannot be compiled
    pub fn as_source(self, excludes: &Excludes) -> RusticResult<OpenDALReadSource> {
        let list_options = ListOptions {
            recursive: true,
            ..Default::default()
        };
        // openDAL lister may entries in random order; hence we collect and sort them here.
        // This also allows to handle listing errors directly
        let mut entries: Vec<_> = self
            .operator
            .lister_options("", list_options)
            .map_err(|err| {
                RusticError::with_source(ErrorKind::Backend, "Error listong openDAL source.", err)
            })?
            .filter_map(|entry| {
                // Ignore not needed root path
                if let Ok(e) = &entry
                    && e.path() == "/"
                {
                    return None;
                }
                entry
                    .inspect_err(|err| warn!("ignoring error on openDAL entry: {err}"))
                    .ok()
            })
            .collect();
        entries.sort_unstable_by(|e1, e2| e1.path().cmp(e2.path()));

        if !excludes.is_empty() {
            let matcher = excludes.as_override()?;
            let mut ignoring: Option<String> = None;

            entries.retain(|e| {
                let path = "/".to_string() + e.path().trim_matches('/');
                let is_dir = e.metadata().is_dir();

                if let Some(prefix) = &ignoring {
                    if path.starts_with(prefix) {
                        return false;
                    }
                    ignoring = None;
                }

                if matcher.matched(&path, is_dir).is_ignore() {
                    {
                        if is_dir {
                            ignoring = Some(path + "/");
                        }
                        false
                    }
                } else {
                    true
                }
            });
        }

        Ok(OpenDALReadSource {
            entries,
            be: Arc::new(self),
        })
    }
}

/// One entry of a listing: `None` where it is not there, and the error
/// otherwise, so a listing that could not be read whole, such as a refused
/// or failed page, fails rather than coming back short
/// (rustic-rs/rustic_core#682).
fn listed(entry: opendal::Result<Entry>, tpe: FileType) -> Option<RusticResult<Entry>> {
    match entry {
        Ok(entry) => Some(Ok(entry)),
        Err(err) if err.kind() == opendal::ErrorKind::NotFound => None,
        Err(err) => Some(Err(RusticError::with_source(
            ErrorKind::Backend,
            "Listing `{type}` failed.",
            err,
        )
        .attach_context("type", tpe.to_string()))),
    }
}

impl ReadBackend for OpenDALBackend {
    /// Returns the location of the backend.
    ///
    /// This is `opendal:<scheme>:<name>` (e.g., `opendal:gdrive:` for Google Drive).
    fn location(&self) -> String {
        let info = self.operator.info();
        format!("opendal:{}:{}", info.scheme(), info.name())
    }

    /// Lists all files of the given type.
    ///
    /// # Arguments
    ///
    /// * `tpe` - The type of the files to list.
    ///
    /// # Notes
    ///
    /// If the file type is `FileType::Config`, this will return a list with a single default id.
    fn list(&self, tpe: FileType) -> RusticResult<Vec<Id>> {
        trace!("listing tpe: {tpe:?}");
        if tpe == FileType::Config {
            return Ok(if config_exists(self.operator.exists("config"))? {
                vec![Id::default()]
            } else {
                Vec::new()
            });
        }

        let path = tpe.dirname().to_string() + "/";
        let list_options = ListOptions {
            recursive: true,
            ..Default::default()
        };

        let lister = self
            .operator
            .lister_options(&path, list_options)
            .map_err(|err| {
                RusticError::with_source(ErrorKind::Backend, "Listing failed for `{type}`", err)
                    .attach_context("type", tpe.to_string())
            })?;
        lister
            .filter_map(|r| {
                let entry = match listed(r, tpe)? {
                    Ok(entry) => entry,
                    Err(err) => return Some(Err(err)),
                };
                let metadata = entry.metadata();
                if !metadata.is_file() {
                    return None;
                }
                Id::parse_some(entry.name(), tpe).map(Ok)
            })
            .collect()
    }

    /// Lists all files with their size of the given type.
    ///
    /// # Arguments
    ///
    /// * `tpe` - The type of the files to list.
    ///
    fn list_with_size(&self, tpe: FileType) -> RusticResult<Vec<(Id, u32)>> {
        fn length(entry: &Metadata, file_name: &str, tpe: FileType) -> Option<u32> {
            let length = entry.content_length();
            length.try_into().inspect_err(|err| {
                    error!("Failed to convert file length {length} of {file_name} to u32 while listing {tpe}: {err}");
                }).ok()
        }

        trace!("listing tpe: {tpe:?}");
        if tpe == FileType::Config {
            return match self.operator.stat("config") {
                Ok(meta) => Ok(vec![(Id::default(), length(&meta, "config", tpe).unwrap_or_default())]),
                Err(err) if err.kind() == opendal::ErrorKind::NotFound => Ok(Vec::new()),
                Err(err) => Err(err).map_err(|err|
                    RusticError::with_source(
                        ErrorKind::Backend,
                        "Getting Metadata of type `{type}` failed in the backend. Please check if `{type}` exists.",
                        err,
                    )
                    .attach_context("type", tpe.to_string())
                ),
            };
        }

        let path = tpe.dirname().to_string() + "/";
        let list_options = ListOptions {
            recursive: true,
            ..Default::default()
        };
        let lister = self
            .operator
            .lister_options(&path, list_options)
            .map_err(|err| {
                RusticError::with_source(ErrorKind::Backend, "Listing failed for `{type}`", err)
                    .attach_context("type", tpe.to_string())
            })?;
        lister
            .filter_map(|r| {
                let entry = match listed(r, tpe)? {
                    Ok(entry) => entry,
                    Err(err) => return Some(Err(err)),
                };
                let metadata = entry.metadata();
                if !metadata.is_file() {
                    return None;
                }
                let name = entry.name();
                let id = Id::parse_some(name, tpe)?;
                let length = length(metadata, name, tpe)?;
                Some(Ok((id, length)))
            })
            .collect()
    }

    fn read_full(&self, tpe: FileType, id: &Id) -> RusticResult<Bytes> {
        trace!("reading tpe: {tpe:?}, id: {id}");

        let path = self.path(tpe, id);
        Ok(self
            .operator
            .read(&path)
            .map_err(|err|
                RusticError::with_source(
                    ErrorKind::Backend,
                    "Reading file `{path}` failed in the backend. Please check if the given path is correct.",
                    err,
                )
                .attach_context("path", path)
                .attach_context("type", tpe.to_string())
                .attach_context("id", id.to_string())
            )?
            .to_bytes())
    }

    fn read_partial(
        &self,
        tpe: FileType,
        id: &Id,
        _cacheable: bool,
        offset: u32,
        length: u32,
    ) -> RusticResult<Bytes> {
        trace!("reading tpe: {tpe:?}, id: {id}, offset: {offset}, length: {length}");
        let range = u64::from(offset)..u64::from(offset + length);
        let path = self.path(tpe, id);
        let read_options = ReadOptions {
            range: range.into(),
            ..Default::default()
        };

        Ok(self
            .operator
            .read_options(&path, read_options)
            .map_err(|err|
                RusticError::with_source(
                    ErrorKind::Backend,
                    "Partially reading file `{path}` failed in the backend. Please check if the given path is correct.",
                    err,
                )
                .attach_context("path", path)
                .attach_context("type", tpe.to_string())
                .attach_context("id", id.to_string())
                .attach_context("offset", offset.to_string())
                .attach_context("length", length.to_string())
            )?
            .to_bytes())
    }

    fn warmup_path(&self, tpe: FileType, id: &Id) -> String {
        // OpenDAL normalizes roots to format `/path/` (with leading and trailing slashes)
        // or just `/` for the storage root. We strip these slashes to get the root prefix
        // and prepend it to the relative path for the warm-up command.
        // This ensures warm-up commands receive the full S3 object key like
        // `rustic/data/03/03dc1178...` instead of just `data/03/03dc1178...`
        let root = self.operator.info().root();
        let root = root.trim_matches('/');
        let relative_path = self.path(tpe, id);

        if root.is_empty() {
            relative_path
        } else {
            format!("{root}/{relative_path}")
        }
    }
}

impl WriteBackend for OpenDALBackend {
    /// Create a repository on the backend.
    fn create(&self) -> RusticResult<()> {
        trace!("creating repo at {:?}", self.location());

        for tpe in ALL_FILE_TYPES {
            let path = tpe.dirname().to_string() + "/";
            self.operator
                .create_dir(&path)
                .map_err(|err|
                    RusticError::with_source(
                        ErrorKind::Backend,
                        "Creating directory `{path}` failed in the backend `{location}`. Please check if the given path is correct.",
                        err,
                    )
                    .attach_context("path", path)
                    .attach_context("location", self.location())
                    .attach_context("type", tpe.to_string())
                )?;
        }
        // Dropbox creates a file's folders as it is uploaded, and serializes an
        // account's writes: 256 folders at once are refused as too many write
        // operations for longer than the retries last.
        //
        // S3 has no folders: each would be an empty object nobody reads, and a
        // service that closes the connection after every answer loses one of the
        // 256 now and then.
        if matches!(self.operator.info().scheme(), "dropbox" | "s3") {
            return Ok(());
        }
        // creating 256 dirs can be slow on remote backends, hence we parallelize it.
        (0u8..=255)
            .into_par_iter()
            .try_for_each(|i| {
                let path = UnixPathBuf::from("data")
                        .join(hex::encode([i]))
                        .to_string_lossy()
                        .to_string()
                        + "/";

                self.operator.create_dir(&path).map_err(|err|
                    RusticError::with_source(
                        ErrorKind::Backend,
                        "Creating directory `{path}` failed in the backend `{location}`. Please check if the given path is correct.",
                        err,
                    )
                    .attach_context("path", path)
                    .attach_context("location", self.location())
                )
            })?;

        Ok(())
    }

    /// Write the given bytes to the given file.
    ///
    /// # Arguments
    ///
    /// * `tpe` - The type of the file.
    /// * `id` - The id of the file.
    /// * `cacheable` - Whether the file is cacheable.
    /// * `buf` - The bytes to write.
    fn write_bytes(
        &self,
        tpe: FileType,
        id: &Id,
        _cacheable: bool,
        content: BytesList,
    ) -> RusticResult<()> {
        trace!("writing tpe: {tpe:?}, id: {id}");
        let filename = self.path(tpe, id);
        _ = self.operator.write(&filename, content.into_vec()).map_err(|err| {
            RusticError::with_source(
                ErrorKind::Backend,
                "Writing file `{path}` failed in the backend. Please check if the given path is correct.",
                err,
            )
            .attach_context("path", filename)
            .attach_context("type", tpe.to_string())
            .attach_context("id", id.to_string())
        })?;

        Ok(())
    }

    /// Remove the given file.
    ///
    /// # Arguments
    ///
    /// * `tpe` - The type of the file.
    /// * `id` - The id of the file.
    /// * `cacheable` - Whether the file is cacheable.
    fn remove(&self, tpe: FileType, id: &Id, _cacheable: bool) -> RusticResult<()> {
        trace!("removing tpe: {tpe:?}, id: {id}");
        let filename = self.path(tpe, id);
        self.operator.delete(&filename).map_err(|err| {
            RusticError::with_source(
                ErrorKind::Backend,
                "Deleting file `{path}` failed in the backend. Please check if the given path is correct.",
                err,
            )
            .attach_context("path", filename)
            .attach_context("type", tpe.to_string())
            .attach_context("id", id.to_string())
        })?;
        Ok(())
    }
}

/// Maps the result of checking for the repository config file.
///
/// Only a missing config file means that no repository exists yet. Other
/// backend errors (authentication, transport, permission, ...) must be
/// propagated instead of being reported as an absent config file.
fn config_exists(result: opendal::Result<bool>) -> RusticResult<bool> {
    match result {
        Ok(exists) => Ok(exists),
        // Some backends report a missing object as an error instead of
        // returning `Ok(false)`.
        Err(err) if err.kind() == opendal::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(RusticError::with_source(
            ErrorKind::Backend,
            "Checking for the presence of `config` in the backend failed.",
            err,
        )
        .ask_report()),
    }
}

#[derive(Debug)]
/// Describes an open file from the local backend.
pub struct OpenFile(Arc<OpenDALBackend>, String);

impl ReadSourceOpen for OpenFile {
    type Reader = StdReader;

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
        let path = self.1;

        let reader = || self.0.operator.reader(&path)?.into_std_read(..);

        let reader = reader()
        .map_err(|err| {
            RusticError::with_source(
                ErrorKind::InputOutput,
                "Failed to open file at `{path}`. Please make sure the file exists and is accessible.",
                err,
            )
            .attach_context("path", path)
        })?;
        Ok(reader)
    }
}

// Walk doesn't implement Debug
#[allow(missing_debug_implementations)]
/// A Lister for a `OpenDALSource`
pub struct OpenDALLister(IntoIter<Entry>, Arc<OpenDALBackend>);

impl Iterator for OpenDALLister {
    type Item = RusticResult<ReadSourceEntry<OpenFile>>;

    fn next(&mut self) -> Option<Self::Item> {
        Ok(self.0.next().map(|e| {
            let path = e.path();
            // strip "/" suffix from dirs
            let path = path.strip_suffix('/').unwrap_or(path);
            let name = OsStr::new(e.name());
            let metadata = e.metadata();
            let node_type = if metadata.is_dir() {
                NodeType::Dir
            } else {
                NodeType::File
            };
            let meta = rustic_core::repofile::Metadata {
                mtime: metadata
                    .last_modified()
                    .map(opendal::raw::Timestamp::into_inner),
                size: metadata.content_length(),
                ..Default::default()
            };
            let node = Node::new_node(name, node_type, meta);
            let open = Some(OpenFile(self.1.clone(), path.to_string()));
            ReadSourceEntry {
                path: path.into(),
                node,
                open,
            }
        }))
        .transpose()
    }
}

#[allow(missing_debug_implementations)]
/// A source to backup using openDAL for the access
pub struct OpenDALReadSource {
    entries: Vec<Entry>,
    be: Arc<OpenDALBackend>,
}

impl ReadSource for OpenDALReadSource {
    type Open = OpenFile;
    type Iter = OpenDALLister;
    /// Returns the size of the source.
    fn size(&self) -> RusticResult<Option<u64>> {
        let size = self
            .entries
            .iter()
            .map(|e| e.metadata().content_length())
            .sum();
        Ok(Some(size))
    }
    fn entries(&self) -> Self::Iter {
        OpenDALLister(self.entries.clone().into_iter(), self.be.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use rstest::rstest;
    use serde::Deserialize;
    use std::{error::Error, fs, path::PathBuf};

    #[rstest]
    #[case("10kB,10MB", Throttle{bandwidth:10_000, burst:10_000_000})]
    #[case("10 kB,10  MB", Throttle{bandwidth:10_000, burst:10_000_000})]
    #[case("10kB, 10MB", Throttle{bandwidth:10_000, burst:10_000_000})]
    #[case(" 10kB,   10MB", Throttle{bandwidth:10_000, burst:10_000_000})]
    #[case("10kiB,10MiB", Throttle{bandwidth:10_240, burst:10_485_760})]
    fn correct_throttle(#[case] input: &str, #[case] expected: Throttle) {
        assert_eq!(Throttle::from_str(input).unwrap(), expected);
    }

    #[rstest]
    #[case("")]
    #[case("10kiB")]
    #[case("no_number,10MiB")]
    #[case("10kB;10MB")]
    fn invalid_throttle(#[case] input: &str) {
        assert!(Throttle::from_str(input).is_err());
    }

    #[rstest]
    #[case(Ok(true), true)]
    #[case(Ok(false), false)]
    #[case(
        Err(opendal::Error::new(opendal::ErrorKind::NotFound, "not found")),
        false
    )]
    fn config_exists_only_treats_not_found_as_absent(
        #[case] result: opendal::Result<bool>,
        #[case] expected: bool,
    ) {
        assert_eq!(config_exists(result).unwrap(), expected);
    }

    #[test]
    fn a_listing_entry_error_fails_unless_not_found() {
        let not_found = listed(
            Err(opendal::Error::new(opendal::ErrorKind::NotFound, "gone")),
            FileType::Snapshot,
        );
        let refused = listed(
            Err(opendal::Error::new(
                opendal::ErrorKind::PermissionDenied,
                "AccessDenied",
            )),
            FileType::Snapshot,
        );
        assert!(not_found.is_none());
        assert!(refused.is_some_and(|entry| entry.is_err()));
    }

    #[test]
    fn config_exists_propagates_backend_errors() {
        let err = config_exists(Err(opendal::Error::new(
            opendal::ErrorKind::Unexpected,
            "b2_authorize_account failed",
        )))
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("Checking for the presence of `config` in the backend failed.")
        );
        assert!(
            err.source()
                .is_some_and(|source| source.to_string().contains("b2_authorize_account failed"))
        );
    }

    #[rstest]
    fn new_opendal_backend(
        #[files("tests/fixtures/opendal/*.toml")] test_case: PathBuf,
    ) -> Result<()> {
        #[derive(Deserialize)]
        struct TestCase {
            path: String,
            options: BTreeMap<String, String>,
        }

        let test: TestCase = toml::from_str(&fs::read_to_string(test_case)?)?;

        _ = OpenDALBackend::new(test.path, test.options)?;
        Ok(())
    }

    /// Only the folder an option names, and only where the option asks.
    #[cfg(feature = "opendal-dropbox")]
    #[rstest]
    #[case(409, r#"{"error_summary":"path/not_found/."}"#)]
    #[case(404, "")]
    fn a_missing_dropbox_folder_fails_its_listing_where_it_is_required(
        #[case] status: u16,
        #[case] body: &'static str,
        #[values("/repo", "/", "/snapshots", "/data")] root: &str,
        #[values(FileType::Snapshot, FileType::Pack)] required_type: FileType,
    ) {
        use crate::{
            dropbox::tests::{FakeDropbox, session},
            missing_folder::{
                DataFolderMissing, REQUIRE_DATA_FOLDER, REQUIRE_SNAPSHOTS_FOLDER,
                SnapshotsFolderMissing,
            },
        };

        opendal::init_default_registry();
        let dropbox = FakeDropbox::new();
        let option = match required_type {
            FileType::Pack => REQUIRE_DATA_FOLDER,
            _ => REQUIRE_SNAPSHOTS_FOLDER,
        };
        let over = |required: Option<&str>| {
            let mut options = BTreeMap::from([("root".to_string(), root.to_string())]);
            if let Some(value) = required {
                _ = options.insert(option.to_string(), value.to_string());
            }
            OpenDALBackend::dropbox_over(dropbox.clone(), session(), options).unwrap()
        };
        let required = over(Some("true"));
        dropbox.answer(status, body);

        for result in [
            required.list(required_type).map(|_| ()),
            required.list_with_size(required_type).map(|_| ()),
        ] {
            let error = result.unwrap_err();
            let error = error.source().unwrap().downcast_ref::<opendal::Error>();
            let missing = error.unwrap().source().unwrap();
            assert!(match required_type {
                FileType::Pack => missing.is::<DataFolderMissing>(),
                _ => missing.is::<SnapshotsFolderMissing>(),
            });
        }
        for tpe in [
            FileType::Index,
            FileType::Key,
            FileType::Pack,
            FileType::Snapshot,
        ] {
            assert!(tpe == required_type || required.list(tpe).unwrap().is_empty());
        }
        for backend in [over(Some("false")), over(None)] {
            assert!(backend.list(required_type).unwrap().is_empty());
        }

        let empty = r#"{"entries":[],"cursor":"c","has_more":false}"#;
        dropbox.answer(200, empty);
        assert!(required.list(required_type).unwrap().is_empty());
    }

    /// Dropbox refuses 256 folders created at once, and needs none of them.
    #[cfg(feature = "opendal-dropbox")]
    #[test]
    fn a_dropbox_repository_is_created_without_the_pack_folders() {
        use crate::dropbox::tests::{FakeDropbox, session};

        opendal::init_default_registry();
        let dropbox = FakeDropbox::new();
        let options = BTreeMap::from([("root".to_string(), "/repo".to_string())]);
        let backend = OpenDALBackend::dropbox_over(dropbox.clone(), session(), options).unwrap();
        backend.create().unwrap();
        let requests = dropbox.requests();
        assert!(requests.iter().any(|(_, body)| body.contains("/repo/data")));
        assert!(
            !requests
                .iter()
                .any(|(_, body)| body.contains("/repo/data/0"))
        );
    }

    /// S3 has no folders, so an upload needs none of the 256.
    #[cfg(feature = "opendal-s3")]
    #[test]
    fn an_s3_repository_is_created_without_the_pack_folders() {
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
            sync::{Arc, Mutex},
            thread,
        };

        opendal::init_default_registry();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        // Ends with the test's process; every request it gets has no body.
        _ = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut lines = BufReader::new(&stream).lines().map_while(Result::ok);
                let request = lines.next().unwrap_or_default();
                lines.take_while(|line| !line.is_empty()).for_each(drop);
                seen.lock().unwrap().push(request);
                _ = (&stream).write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        });
        let options = [
            ("endpoint", endpoint.as_str()),
            ("bucket", "bucket"),
            ("root", "/repo"),
            ("region", "us-east-1"),
            ("access_key_id", "id"),
            ("secret_access_key", "secret"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let backend = OpenDALBackend::new("s3", BTreeMap::from(options)).unwrap();
        backend.create().unwrap();

        let requests = requests.lock().unwrap().clone();
        assert!(
            requests
                .iter()
                .any(|line| line.starts_with("PUT /bucket/repo/data/ ")),
            "{requests:?}"
        );
        assert!(
            !requests
                .iter()
                .any(|line| line.contains("/repo/data/") && !line.contains("/repo/data/ ")),
            "{requests:?}"
        );
    }

    /// Test `warmup_path` includes root prefix when root is configured
    #[rstest]
    #[case("s3_aws", "path/to/repo/data/")] // root = "/path/to/repo"
    #[case("s3_idrive", "data/")] // root = "/"
    fn test_warmup_path_respects_root(
        #[case] fixture: &str,
        #[case] expected_prefix: &str,
    ) -> Result<()> {
        #[derive(Deserialize)]
        struct TestCase {
            path: String,
            options: BTreeMap<String, String>,
        }

        let fixture_path = PathBuf::from(format!("tests/fixtures/opendal/{fixture}.toml"));
        let test: TestCase = toml::from_str(&fs::read_to_string(fixture_path)?)?;
        let backend = OpenDALBackend::new(test.path, test.options)?;

        let id: Id = "03dc1178e4e54f69beaf35dd9d4256a5a600e9fa3452b9db80bd649938923e67".parse()?;
        let path = backend.warmup_path(FileType::Pack, &id);

        assert!(
            path.starts_with(expected_prefix),
            "warmup_path should start with '{expected_prefix}', got: {path}"
        );
        // Verify no double slashes
        assert!(
            !path.contains("//"),
            "warmup_path should not contain double slashes: {path}"
        );

        Ok(())
    }

    #[test]
    fn opendal_error_display_is_single_line() {
        let err = opendal::Error::new(opendal::ErrorKind::Unexpected, "send http request")
            .with_operation("read")
            .with_context("url", "https://example.com/index/abc")
            .set_source(std::io::Error::other(
                "connection closed before message completed",
            ));

        let display = err.to_string();
        let debug = format!("{err:?}");
        assert!(
            !display.contains('\n'),
            "Display should be one line, got: {display:?}"
        );
        assert!(
            debug.contains("Context:"),
            "Debug should dump context, got: {debug}"
        );
    }
}
