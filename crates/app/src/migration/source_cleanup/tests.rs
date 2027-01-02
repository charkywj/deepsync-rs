use super::*;

async fn remove_entry(source: &StorageContext, destination: &StorageContext, entry: &ObservedEntry) -> Result<()> {
    super::remove_entry(
        source,
        destination,
        entry,
        &SourceCleanupCheck::new(Duration::from_secs(1), Duration::from_secs(3), CancellationToken::new()),
        None,
    )
    .await
}
use crate::migration::file_copy::{CopyOptions, copy_file, metadata::set_entry_metadata};
use crate::observed_fixtures::observation;
use crate::scan::observe_path;
use crate::storage_factory::{CreateStorageOptions, create_storage};
use data_mover::model::{BackendKind, EntryKind};
use std::fs::{File, FileTimes};
use std::path::Path;
use std::time::UNIX_EPOCH;

#[tokio::test]
async fn skipped_slash_object_never_reaches_source_purge() -> Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("a"), b"retained")?;
    let storage = create_storage(root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let entry = observation(
        BackendKind::S3,
        "a/".into(),
        EntryKind::File,
        8,
        [0; 3],
        None,
        None,
        None,
        None,
    );
    remove_entry(&storage, &storage, &entry).await?;
    assert_eq!(std::fs::read(root.path().join("a"))?, b"retained");
    Ok(())
}

#[tokio::test]
async fn changed_source_is_retained_and_cleanup_never_recurses() -> Result<()> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("tree"))?;
    std::fs::write(root.path().join("tree/file"), b"before")?;
    let storage = create_storage(root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let file = observe_path(storage.storage(), Path::new("tree/file")).await?;
    let directory = observe_path(storage.storage(), Path::new("tree")).await?;
    std::fs::write(root.path().join("tree/file"), b"changed and longer")?;
    assert!(remove_entry(&storage, &storage, &file).await.is_err());
    assert!(remove_entry(&storage, &storage, &directory).await.is_err());
    assert_eq!(std::fs::read(root.path().join("tree/file"))?, b"changed and longer");
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn mode_only_copy_to_numeric_target_keeps_source() -> Result<()> {
    use data_mover::metadata::RefusalCause;
    use data_mover::model::{MetadataObservation, PermissionFacts};

    let root = tempfile::tempdir()?;
    let dest = tempfile::tempdir()?;
    let source = create_storage(root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(dest.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    std::fs::write(root.path().join("file"), b"payload")?;
    let entry = observe_path(source.storage(), Path::new("file")).await?;
    let mut metadata = entry.metadata().clone();
    metadata.set_ownership_mode(MetadataObservation::Unsupported);
    let entry = Arc::new(
        entry
            .with_metadata(metadata)
            .with_permissions(Some(Box::new(PermissionFacts {
                owner: None,
                group: None,
                mode: Some(0o640),
            })))
            .map_err(StorageError::from)?,
    );
    copy_file(&source, &target, &entry, CopyOptions::default(), None).await?;
    assert!(matches!(
        remove_entry(&source, &target, &entry).await,
        Err(AppError::StorageError(StorageError::MetadataPlan(error)))
            if matches!(error.cause(), RefusalCause::LossRejected(_))
    ));
    assert_eq!(std::fs::read(root.path().join("file"))?, b"payload");
    assert_eq!(std::fs::read(dest.path().join("file"))?, b"payload");
    Ok(())
}

#[tokio::test]
async fn confirmed_entry_cleanup_is_idempotent() -> Result<()> {
    let root = tempfile::tempdir()?;
    let destination_root = tempfile::tempdir()?;
    std::fs::write(root.path().join("file"), b"payload")?;
    let storage = create_storage(root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let entry = observe_path(storage.storage(), Path::new("file")).await?;
    let target = create_storage(
        destination_root.path().to_str().unwrap(),
        CreateStorageOptions::default(),
    )
    .await?;
    copy_file(
        &storage,
        &target,
        &Arc::new(entry.clone()),
        CopyOptions::default(),
        None,
    )
    .await?;
    // 即使内容相同，修改时间不符也不能删源。仅访问时间变化时允许重复确认。
    let file = File::open(destination_root.path().join("file"))?;
    let modified = file.metadata()?.modified()?;
    file.set_times(FileTimes::new().set_modified(UNIX_EPOCH))?;
    assert!(matches!(
        remove_entry(&storage, &target, &entry).await,
        Err(AppError::StorageError(StorageError::MetadataVerification(_)))
    ));
    assert!(root.path().join("file").try_exists()?);
    file.set_times(FileTimes::new().set_modified(modified).set_accessed(UNIX_EPOCH))?;
    remove_entry(&storage, &target, &entry).await?;
    remove_entry(&storage, &target, &entry).await?;
    assert!(!root.path().join("file").exists());
    assert_eq!(std::fs::read(destination_root.path().join("file"))?, b"payload");
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn link_cleanup_checks_raw_target_and_mtime_but_not_access_time() -> Result<()> {
    use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};
    use std::os::unix::fs::symlink;

    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    let source = create_storage(src.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(dst.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let make_link = |root: &Path, raw: &str, accessed, modified| {
        let path = root.join("link");
        symlink(raw, &path).unwrap();
        let times = Timestamps {
            last_access: Timespec {
                tv_sec: accessed,
                tv_nsec: 0,
            },
            last_modification: Timespec {
                tv_sec: modified,
                tv_nsec: 0,
            },
        };
        utimensat(CWD, &path, &times, AtFlags::SYMLINK_NOFOLLOW).unwrap();
    };
    make_link(src.path(), "missing", 10, 12);
    let entry = observe_path(source.storage(), Path::new("link")).await?;
    // 两个目标的 atime 都不同。仅 mtime 不同时应拒绝属性，mtime 相同时应继续检查链接原值。
    for (raw, modified) in [("missing", 13), ("changed", 12)] {
        make_link(dst.path(), raw, 20, modified);
        let result = remove_entry(&source, &target, &entry).await;
        if modified == 13 {
            assert!(matches!(
                result,
                Err(AppError::StorageError(StorageError::MetadataVerification(_)))
            ));
        } else {
            assert!(matches!(
                result,
                Err(AppError::StorageError(StorageError::TargetPublicationChanged { .. }))
            ));
        }
        assert!(src.path().join("link").is_symlink());
        std::fs::remove_file(dst.path().join("link"))?;
    }
    Ok(())
}

#[tokio::test]
async fn child_removal_does_not_replace_the_original_directory_mtime() -> Result<()> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    std::fs::create_dir(source_root.path().join("tree"))?;
    std::fs::write(source_root.path().join("tree/file"), b"payload")?;
    let source = create_storage(source_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(target_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let directory = observe_path(source.storage(), Path::new("tree")).await?;
    let file = Arc::new(observe_path(source.storage(), Path::new("tree/file")).await?);
    copy_file(&source, &target, &file, CopyOptions::default(), None).await?;
    set_entry_metadata(target.storage(), &directory, None).await?;
    let expected = std::fs::metadata(target_root.path().join("tree"))?.modified()?;
    remove_entry(&source, &target, &file).await?;
    remove_entry(&source, &target, &directory).await?;
    assert!(!source_root.path().join("tree").exists());
    assert_eq!(
        std::fs::metadata(target_root.path().join("tree"))?.modified()?,
        expected
    );
    assert_eq!(std::fs::read(target_root.path().join("tree/file"))?, b"payload");
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn ownership_changes_after_copy_preserve_the_source_file_and_directory() -> Result<()> {
    use data_mover::model::MetadataFamily;
    use std::os::unix::fs::PermissionsExt;

    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    let source = create_storage(source_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(target_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    for directory in [false, true] {
        let name = if directory { "directory" } else { "file" };
        let path = source_root.path().join(name);
        if directory {
            std::fs::create_dir(&path)?;
        } else {
            std::fs::write(&path, b"payload")?;
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))?;
        let entry = observe_path(source.storage(), Path::new(name)).await?;
        if directory {
            std::fs::create_dir(target_root.path().join(name))?;
            set_entry_metadata(target.storage(), &entry, None).await?;
        } else {
            copy_file(&source, &target, &Arc::new(entry.clone()), CopyOptions::default(), None).await?;
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o750))?;
        assert!(matches!(remove_entry(&source, &target, &entry).await,
            Err(AppError::StorageError(StorageError::SourceMetadataChanged { families, .. }))
            if families == [MetadataFamily::OwnershipMode]));
        assert!(path.exists());
        assert!(target_root.path().join(name).exists());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn xattr_changes_after_copy_keep_both_original_target_and_changed_source() -> Result<()> {
    use crate::scan::observe_path_with_plan;
    use data_mover::model::{ExtendedAttribute, MetadataFamily, ObservationMode, ObservationPlan, StoragePath};
    use data_mover::storage::MetadataMutation;

    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    std::fs::write(source_root.path().join("file"), b"payload")?;
    let source = create_storage(source_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(target_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let path = StoragePath::new("file").map_err(StorageError::from)?;
    let attributes =
        |value: &[u8]| vec![ExtendedAttribute::new(b"user.cleanup-proof".to_vec(), value.to_vec()).unwrap()];
    source
        .storage()
        .metadata()?
        .apply(
            &path,
            MetadataMutation::Xattrs(attributes(b"before")),
            CancellationToken::new(),
        )
        .await?;
    let plan = ObservationPlan::default()
        .with_xattrs(ObservationMode::Required)
        .with_timestamps(ObservationMode::InlineOnly)
        .with_ownership_mode(ObservationMode::InlineOnly);
    let entry = observe_path_with_plan(source.storage(), Path::new("file"), plan).await?;
    // SELinux 等系统属性可能由文件系统自动附加，先核对本用例写入的属性。
    let before = entry.metadata().xattrs().value().unwrap();
    assert!(before.contains(&attributes(b"before")[0]));
    copy_file(&source, &target, &Arc::new(entry.clone()), CopyOptions::default(), None).await?;
    source
        .storage()
        .metadata()?
        .apply(
            &path,
            MetadataMutation::Xattrs(attributes(b"after")),
            CancellationToken::new(),
        )
        .await?;
    assert!(matches!(remove_entry(&source, &target, &entry).await,
        Err(AppError::StorageError(StorageError::SourceMetadataChanged { families, .. }))
        if families == [MetadataFamily::Xattrs]));
    let actual_source = observe_path_with_plan(source.storage(), Path::new("file"), plan).await?;
    let actual_target = observe_path_with_plan(target.storage(), Path::new("file"), plan).await?;
    let mut after = before.clone();
    let attr = after
        .iter_mut()
        .find(|attr| attr.name() == b"user.cleanup-proof")
        .unwrap();
    *attr = attributes(b"after").remove(0);
    assert_eq!(actual_source.metadata().xattrs().value(), Some(&after));
    assert_eq!(actual_target.metadata().xattrs().value(), Some(before));
    assert_eq!(std::fs::read(source_root.path().join("file"))?, b"payload");
    assert_eq!(std::fs::read(target_root.path().join("file"))?, b"payload");
    Ok(())
}
