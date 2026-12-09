use anyhow::Result;
use insta::assert_debug_snapshot;
use rstest::rstest;
use tempfile::tempdir;

use rustic_core::CheckOptions;

use crate::{repo_from_fixture, tar_gz_testdata};

#[rstest]
#[case("repo-data-missing.tar.gz")]
#[case("repo-duplicates.tar.gz")]
// #[case("repo-index-missing-blob.tar.gz")] TODO: Activate when paths are identical for unix/windows
#[case("repo-index-missing.tar.gz")]
#[case("repo-mixed.tar.gz")]
#[case("repo-obsolete-index.tar.gz")]
#[case("repo-unreferenced-data.tar.gz")]
#[case("repo-unused-data-missing.tar.gz")]
fn test_check(#[case] repo_file: &str) -> Result<()> {
    // unpack repo
    let dir = tempdir()?;
    let repo = repo_from_fixture(&dir, repo_file)?;

    let opts = CheckOptions::default().read_data(true);
    let check_results = repo.check(opts)?;
    assert_debug_snapshot!(repo_file, check_results);

    Ok(())
}

/// A repository index file that differs from its cached copy is reported, since the check compares
/// the cache with the repository and not with itself (rustic-rs/rustic_core#678).
#[rstest]
fn test_check_reports_a_repository_file_that_differs_from_its_cached_copy(
    tar_gz_testdata: Result<crate::TestSource>,
) -> Result<()> {
    use std::sync::Arc;

    use rustic_core::{
        BackupOptions, ConfigOptions, Credentials, FileType, KeyOptions, ReadBackend, Repository,
        RepositoryBackends, RepositoryOptions, WriteBackend,
        repofile::{MasterKey, SnapshotFile},
    };
    use rustic_testing::backend::in_memory_backend::InMemoryBackend;

    let source = tar_gz_testdata?;
    let cache = tempdir()?;
    let be = Arc::new(InMemoryBackend::new());
    let repo = Repository::new(
        &RepositoryOptions::default().cache_dir(cache.path().to_path_buf()),
        &RepositoryBackends::new(be.clone(), None),
    )?
    .init(
        &Credentials::Masterkey(MasterKey::new()),
        &KeyOptions::default(),
        &ConfigOptions::default(),
    )?
    .to_indexed_ids()?;
    let _ = repo.backup(
        &BackupOptions::default(),
        &source.path_list(),
        SnapshotFile::default(),
    )?;
    let repo = repo.drop_index();
    assert!(repo.check(CheckOptions::default())?.is_ok().is_ok());

    // the same size, as a flipped bit leaves it
    let index = be.list(FileType::Index)?[0];
    let mut bytes = be.read_full(FileType::Index, &index)?.to_vec();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    be.remove(FileType::Index, &index, false)?;
    be.write_bytes(FileType::Index, &index, false, bytes.into())?;

    let results = repo.check(CheckOptions::default())?;

    assert!(
        format!("{results:?}").contains("CacheMismatch"),
        "{results:?}"
    );
    Ok(())
}
