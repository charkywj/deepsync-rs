#![allow(clippy::unwrap_used)]

use crate::copy_bytes::CopyBytes;
#[cfg(unix)]
use crate::copy_metadata_log;
use std::path::Path;
use std::sync::Arc;
#[cfg(unix)]
use tracing::subscriber::with_default;

use data_mover::model::{FailureClass, MetadataFamily, MetadataObservation, MetadataObservations, Transience};

use super::{CopyOptions, VersionFailureContext, copy_file, transfer};
use crate::error::{AppError, Result, StorageError};
use crate::scan::observe_path;
use crate::storage_factory::{CreateStorageOptions, create_storage};

#[tokio::test]
async fn failed_source_metadata_does_not_block_data_and_reports_every_failed_family() -> Result<()> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    std::fs::write(source_root.path().join("file"), b"readable payload")?;
    let source = create_storage(source_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(target_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let entry = observe_path(source.storage(), Path::new("file")).await?.with_metadata(
        MetadataObservations::new(
            MetadataObservation::NotRequested,
            MetadataObservation::NotRequested,
            MetadataObservation::NotRequested,
            MetadataObservation::Failed {
                class: FailureClass::PermissionDenied,
                transience: Transience::Permanent,
            },
            MetadataObservation::Failed {
                class: FailureClass::Timeout,
                transience: Transience::Transient,
            },
        )
        .map_err(StorageError::from)?,
    );
    let bytes = Arc::new(CopyBytes::default());
    let error = copy_file(
        &source,
        &target,
        &Arc::new(entry),
        CopyOptions {
            bytes_counter: Some(Arc::clone(&bytes)),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap_err();
    let source_error = match error {
        AppError::StorageError(StorageError::PublishedDataMetadata { data, source }) => {
            assert_eq!(data.transferred_bytes, b"readable payload".len() as u64);
            assert!(data.metadata.is_none());
            *source
        }
        other => panic!("expected completed data with metadata failure, got {other:?}"),
    };
    match source_error {
        StorageError::SourceMetadataAcquisitionFailed { failures, .. } => {
            assert_eq!(failures.len(), 2);
            assert!(
                failures
                    .iter()
                    .any(|failure| failure.family == MetadataFamily::OwnershipMode
                        && failure.class == FailureClass::PermissionDenied)
            );
            assert!(
                failures
                    .iter()
                    .any(|failure| failure.family == MetadataFamily::Timestamps
                        && failure.class == FailureClass::Timeout)
            );
        }
        other => panic!("expected source metadata acquisition failure, got {other:?}"),
    }
    assert_eq!(std::fs::read(target_root.path().join("file"))?, b"readable payload");
    assert_eq!(std::fs::read(source_root.path().join("file"))?, b"readable payload");
    assert_eq!(bytes.published(), b"readable payload".len() as u64);
    Ok(())
}

#[tokio::test]
async fn data_and_source_metadata_failures_are_both_preserved_with_zero_completed_bytes()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    std::fs::write(source_root.path().join("file"), b"payload")?;
    std::fs::write(target_root.path().join("file"), b"old target")?;
    let source = create_storage(source_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let target = create_storage(target_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let entry = Arc::new(
        observe_path(source.storage(), Path::new("file")).await?.with_metadata(
            MetadataObservations::new(
                MetadataObservation::NotRequested,
                MetadataObservation::NotRequested,
                MetadataObservation::NotRequested,
                MetadataObservation::NotRequested,
                MetadataObservation::Failed {
                    class: FailureClass::Timeout,
                    transience: Transience::Transient,
                },
            )
            .map_err(StorageError::from)?,
        ),
    );
    std::fs::remove_file(source_root.path().join("file"))?;
    let bytes = Arc::new(CopyBytes::default());
    let error = transfer::copy_current(
        &source,
        &target,
        &entry,
        &CopyOptions {
            bytes_counter: Some(bytes.clone()),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap_err();
    let StorageError::TransferAndMetadata { data, metadata } = &error else {
        panic!("both causes must remain typed: {error:?}");
    };
    assert!(matches!(data.as_ref(), StorageError::Transfer(_)));
    assert!(
        matches!(metadata.as_ref(), StorageError::SourceMetadataAcquisitionFailed { failures, .. } if failures.len() == 1)
    );
    let context = VersionFailureContext::for_error(&error, source.roles.kind(), target.roles.kind());
    assert!(!context.metadata_only);
    assert!(error.to_string().contains("源端元数据获取失败"));
    assert!(error.to_string().contains("Timeout"));
    assert_eq!(bytes.published(), 0);
    assert_eq!(std::fs::read(target_root.path().join("file"))?, b"old target");
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn checkpoint_preserves_mode_without_fabricating_numeric_ownership()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    use crate::observed_fixtures::with_independent_permissions;
    use data_mover::model::{PermissionFacts, PrincipalIdentity};
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use task_model::TransferMode;

    let src = tempfile::tempdir()?;
    let dst = tempfile::tempdir()?;
    let source = create_storage(&src.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let target = create_storage(&dst.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    for (name, group) in [("unmapped", None), ("partial", Some(PrincipalIdentity::Numeric(42)))] {
        let file = src.path().join(name);
        std::fs::write(&file, b"payload")?;
        let entry = observe_path(source.storage(), Path::new(name)).await?;
        let entry = Arc::new(with_independent_permissions(
            entry,
            MetadataObservation::Unsupported,
            PermissionFacts {
                owner: None,
                group: group.clone(),
                mode: Some(0o6640),
            },
        ));
        let options = CopyOptions {
            transfer_mode: TransferMode::Checkpoint,
            enable_integrity_check: true,
            ..Default::default()
        };
        transfer::copy_current(&source, &target, &entry, &options, None).await?;
        let published = dst.path().join(name);
        assert_eq!(std::fs::read(published.as_path())?, b"payload");
        assert_eq!(std::fs::read(file)?, b"payload");
        let actual = std::fs::metadata(published)?;
        assert_eq!(actual.permissions().mode() & 0o7777, 0o640);
        assert_eq!(actual.uid(), std::fs::metadata(dst.path())?.uid());
        assert_eq!(entry.permissions().unwrap().group, group);
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn unsupported_ownership_requires_mode_and_cannot_discard_a_numeric_pair()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    use super::metadata::{MetadataUse, copied_metadata_plan, ownership_error};
    use crate::observed_fixtures::file_without_numeric_owner;
    use data_mover::metadata::{RefusalCause, SemanticLoss};
    use data_mover::model::{BackendKind, ObservedEntry, PermissionFacts, PrincipalIdentity};
    use task_model::observation::ObservedView;

    let dst = tempfile::tempdir()?;
    let target = create_storage(&dst.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let entry = file_without_numeric_owner(BackendKind::Nfs, None, MetadataObservation::Unsupported);
    let plan = |entry: &ObservedEntry| {
        copied_metadata_plan(
            target.storage(),
            ObservedView {
                entry,
                version_index: None,
            },
            MetadataUse::Publication,
        )
    };
    let error = ownership_error(
        plan(&entry).unwrap_err(),
        BackendKind::Nfs,
        ObservedView {
            entry: &entry,
            version_index: None,
        },
    );
    assert!(matches!(error, StorageError::MetadataPlan(err) if err.cause() == RefusalCause::SourceCannotObserve));
    let entry = file_without_numeric_owner(BackendKind::Nfs, Some(0o640), MetadataObservation::Unsupported);
    let job = tempfile::tempdir()?;
    let (subscriber, log) = copy_metadata_log::subscriber(job.path())?;
    let mapped = with_default(subscriber, || plan(&entry))?;
    let warning = std::fs::read_to_string(log)?;
    for field in [
        "path=file",
        "source=Nfs",
        "target=Local",
        "UID/GID",
        "loss=OwnerAndGroupUnmapped",
    ] {
        assert!(warning.contains(field), "missing {field} in {warning}");
    }
    assert!(mapped.carries_mode());
    assert!(
        mapped
            .loss_report()
            .losses()
            .contains(&(MetadataFamily::OwnershipMode, SemanticLoss::OwnerAndGroupUnmapped))
    );
    for (backend, expected_loss) in [
        (BackendKind::Nfs, SemanticLoss::OwnerAndGroupUnmapped),
        (BackendKind::Hdfs, SemanticLoss::OwnerAndGroupDropped),
    ] {
        let source = file_without_numeric_owner(backend, Some(0o640), MetadataObservation::Unsupported);
        let view = ObservedView {
            entry: &source,
            version_index: None,
        };
        let refusal = copied_metadata_plan(target.storage(), view, MetadataUse::SourceCleanup).unwrap_err();
        let error = ownership_error(refusal, BackendKind::Nfs, view);
        let message = error.to_string();
        assert!(message.contains(&format!("源端 {backend:?} 无法还原完整数字 UID/GID")));
        assert!(message.contains("目标端 NFS") && message.contains("禁止删源"));
        assert!(!message.contains("写权限"));
        assert!(matches!(error, StorageError::NfsOwnership { source, .. }
            if matches!(source.as_ref(), StorageError::MetadataPlan(err) if err.cause() == RefusalCause::LossRejected(expected_loss))));
    }
    let entry = entry.with_permissions(Some(Box::new(PermissionFacts {
        owner: Some(PrincipalIdentity::Numeric(42)),
        group: Some(PrincipalIdentity::Numeric(43)),
        mode: Some(0o640),
    })))?;
    assert!(
        matches!(plan(&entry), Err(StorageError::MetadataPlan(err)) if matches!(err.cause(), RefusalCause::LossRejected(_)))
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn only_nfs_ownership_mismatch_reports_the_expected_numeric_identity()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    use super::metadata::ownership_error;
    use data_mover::metadata::MetadataVerificationError;
    use data_mover::model::BackendKind;
    use task_model::observation::ObservedView;

    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("file"), b"data")?;
    let source = create_storage(root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
    let entry = observe_path(source.storage(), Path::new("file")).await?;
    let view = ObservedView {
        entry: &entry,
        version_index: None,
    };
    let owner = view.metadata().ownership_mode().value().unwrap();
    for (backend, family, hint) in [
        (BackendKind::Nfs, MetadataFamily::OwnershipMode, true),
        (BackendKind::Nfs, MetadataFamily::Timestamps, false),
        (BackendKind::Local, MetadataFamily::OwnershipMode, false),
    ] {
        let error = StorageError::MetadataVerification(MetadataVerificationError::Mismatch {
            path: entry.path().clone(),
            families: vec![family],
            observation_failures: vec![],
        });
        let original = error.to_string();
        let error = ownership_error(error, backend, view);
        let context = VersionFailureContext::for_error(&error, entry.backend_kind(), backend);
        assert_eq!(context.phase, "target_metadata_verify");
        assert!(context.metadata_only);
        let reason = error.to_string();
        if hint {
            assert!(reason.contains(&format!(
                "UID={} GID={} mode={:04o}",
                owner.uid,
                owner.gid,
                owner.mode & 0o7777
            )));
            assert!(reason.contains("owner/owner_group"));
        } else {
            assert_eq!(reason, original);
        }
    }
    Ok(())
}
