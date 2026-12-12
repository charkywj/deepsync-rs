//! 从已捕获的原生观察编译复制元数据计划。
use crate::error::storage::{Result, StorageError, operation};
use crate::storage_factory::path;
use data_mover::model::*;
use data_mover::storage::{CopiedAclTarget, MetadataMutation, SourceDescriptor, Storage, StorageRoleFailure};
use std::path::Path;
use tokio_util::sync::CancellationToken;

use data_mover::{
    metadata::{
        AclTarget, ApplicationFailureKind, MetadataPlan, MetadataPlanRequest, MetadataPolicies, MetadataPolicy,
        MetadataTarget, MetadataVerificationError, OwnershipTarget, TimestampTarget, TimestampTargetCapability,
        ValueTarget, compile_copied_metadata_plan,
    },
    storage::{CopiedOwnershipTarget, CopiedTimestampTarget, CopiedValueTarget},
};
use task_model::observation::ObservedView;

/// 从已捕获的值编译计划；不回读源端，也不修改最终路径。
pub(crate) fn copied_metadata_plan(destination: &Storage, entry: ObservedView<'_>) -> Result<MetadataPlan> {
    compile_copy_metadata(destination, entry, entry.metadata())
}

fn compile_copy_metadata(
    destination: &Storage, entry: ObservedView<'_>, observations: &MetadataObservations,
) -> Result<MetadataPlan> {
    let staged = destination.staged_destination()?;
    let target = staged.copied_metadata_target();
    let ownership = observations.ownership_mode().value();
    let mode = entry.mode().map(|mode| mode & 0o7777);
    let owner_permitted = ownership.is_none_or(|owner| staged.may_set_owner(owner.uid, owner.gid));
    let ownership_target = match target.map(|target| target.ownership) {
        Some(CopiedOwnershipTarget::Numeric) if owner_permitted => OwnershipTarget::Numeric,
        Some(CopiedOwnershipTarget::Numeric) => OwnershipTarget::NotPermitted,
        Some(CopiedOwnershipTarget::ModeOnly) => OwnershipTarget::ModeOnly,
        _ => OwnershipTarget::NotApplicable,
    };
    let timestamps = match target.map(|target| target.timestamps) {
        Some(CopiedTimestampTarget::Stored(precision)) => TimestampTargetCapability::Supported(TimestampTarget {
            precision,
            accessed: true,
            modified: true,
            created: false,
        }),
        _ => TimestampTargetCapability::Unsupported,
    };
    let policies = MetadataPolicies::default()
        .with_acl(
            if !matches!(target.map(|target| target.acl), Some(CopiedAclTarget::Encoding(_)))
                || matches!(
                    observations.acl(),
                    MetadataObservation::NotRequested | MetadataObservation::NotApplicable
                )
            {
                MetadataPolicy::Omit
            } else {
                MetadataPolicy::RequireExact
            },
        )
        .with_xattrs(
            if !target.is_some_and(|target| target.xattrs == CopiedValueTarget::Supported)
                || matches!(
                    observations.xattrs(),
                    MetadataObservation::NotRequested | MetadataObservation::NotApplicable
                )
            {
                MetadataPolicy::Omit
            } else {
                MetadataPolicy::RequireExact
            },
        )
        .with_ownership_mode(
            if !matches!(
                observations.ownership_mode(),
                MetadataObservation::NotRequested | MetadataObservation::NotApplicable
            ) && matches!(
                target.map(|target| target.ownership),
                Some(CopiedOwnershipTarget::Numeric)
            ) {
                MetadataPolicy::RequireExact
            } else if ownership.is_none() && mode.is_none() {
                MetadataPolicy::BestEffort
            } else {
                MetadataPolicy::AllowKnownLoss
            },
        )
        .with_timestamps(
            if observations.timestamps().value().is_some()
                && matches!(timestamps, TimestampTargetCapability::Supported(_))
            {
                MetadataPolicy::AllowKnownLoss
            } else {
                MetadataPolicy::BestEffort
            },
        )
        .with_tags(
            if !target.is_some_and(|target| target.tags == CopiedValueTarget::Supported)
                || matches!(
                    observations.tags(),
                    MetadataObservation::NotRequested | MetadataObservation::NotApplicable
                )
            {
                MetadataPolicy::Omit
            } else {
                MetadataPolicy::RequireExact
            },
        );
    Ok(compile_copied_metadata_plan(
        &MetadataPlanRequest {
            observations,
            target: MetadataTarget {
                acl: match target.map(|target| target.acl) {
                    Some(CopiedAclTarget::Encoding(encoding)) => AclTarget::Encoding(encoding),
                    _ => AclTarget::NotApplicable,
                },
                xattrs: if target.is_some_and(|target| target.xattrs == CopiedValueTarget::Supported) {
                    ValueTarget::Supported
                } else {
                    ValueTarget::NotApplicable
                },
                tags: if target.is_some_and(|target| target.tags == CopiedValueTarget::Supported) {
                    ValueTarget::Supported
                } else {
                    ValueTarget::Unsupported
                },
                ownership_mode: ownership_target,
                timestamps,
            },
            policies,
            principal_mapper: None,
        },
        ownership.is_none().then_some(mode).flatten(),
        false,
        true,
        entry.entry.kind(),
    )?)
}

pub(crate) async fn set_metadata(
    storage: &Storage, value: &Path, atime: Option<i64>, mtime: Option<i64>, uid: Option<u32>, gid: Option<u32>,
    mode: Option<u32>,
) -> Result<()> {
    let destination = storage.staged_destination()?;
    let capabilities = destination
        .copied_metadata_target()
        .ok_or_else(|| operation("destination does not advertise copied metadata support"))?;
    let metadata = storage.metadata()?;
    let p = path(value)?;
    let cancel = CancellationToken::new();
    // 旧 NAS mode 包含文件类型位；角色层的修改接口只接受权限位。
    let mode = mode.map(|value| value & 0o7777);
    if let (CopiedOwnershipTarget::Numeric, Some(uid), Some(gid), Some(mode)) = (capabilities.ownership, uid, gid, mode)
        && destination.may_set_owner(uid, gid)
    {
        metadata
            .apply(
                &p,
                MetadataMutation::NumericOwnership(OwnershipMode { uid, gid, mode }),
                cancel.clone(),
            )
            .await?;
    } else if let Some(mode) = mode
        && capabilities.ownership != CopiedOwnershipTarget::Unsupported
    {
        metadata.apply(&p, MetadataMutation::Mode(mode), cancel.clone()).await?;
    }
    if let CopiedTimestampTarget::Stored(precision) = capabilities.timestamps
        && (atime.is_some() || mtime.is_some())
    {
        let aligned = |value: i64| {
            let quantum = precision.quantum_nanos();
            StorageTimestamp::new(i128::from(value).div_euclid(quantum) * quantum, precision)
                .unwrap_or_else(|_| unreachable!("quantized timestamp is aligned"))
        };
        metadata
            .apply(
                &p,
                MetadataMutation::Timestamps(TimestampMetadata {
                    accessed: atime.map(aligned),
                    modified: mtime.map(aligned),
                    created: None,
                }),
                cancel,
            )
            .await?;
    }
    Ok(())
}

pub(crate) async fn set_entry_metadata(
    storage: &Storage, entry: &ObservedEntry, cancel: Option<CancellationToken>,
) -> Result<()> {
    let view = ObservedView {
        entry,
        version_index: entry
            .history()
            .and_then(|history| history.records().iter().position(|record| record.is_latest())),
    }
    .payload();
    set_item_metadata(storage, view, None, None, cancel).await.map(|_| ())
}

/// 核对捕获结果并编译计划；不查询源端，也不应用目标元数据。
pub(crate) fn captured_metadata_plan(storage: &Storage, view: ObservedView<'_>) -> Result<MetadataPlan> {
    validate_captured_metadata(view)?;
    copied_metadata_plan(storage, view)
}

/// 访问时间在发布完成后可随任一端的正常读取变化，删源复核使用其余复制属性。
pub(crate) fn source_cleanup_metadata_plan(storage: &Storage, view: ObservedView<'_>) -> Result<MetadataPlan> {
    validate_captured_metadata(view)?;
    let mut observations = view.metadata().clone();
    if let MetadataObservation::Value { value, provenance } = observations.timestamps().clone() {
        observations.set_timestamps(MetadataObservation::Value {
            value: TimestampMetadata {
                accessed: None,
                ..value
            },
            provenance,
        });
    }
    compile_copy_metadata(storage, view, &observations)
}

fn validate_captured_metadata(view: ObservedView<'_>) -> Result<()> {
    let failures: Vec<_> = view.metadata().failures().collect();
    if !failures.is_empty() {
        return Err(StorageError::SourceMetadataAcquisitionFailed {
            path: view.source_path()?,
            version: view.version().map(|_| view.version_id().to_owned()),
            failures,
        });
    }
    Ok(())
}

pub(crate) async fn set_item_metadata(
    storage: &Storage, view: ObservedView<'_>, target_version: Option<&str>, current_anchor: Option<EntryIdentityKey>,
    cancel: Option<CancellationToken>,
) -> Result<SourceDescriptor> {
    let plan = captured_metadata_plan(storage, view)?;
    let cancel = cancel.unwrap_or_default();
    let metadata = storage.metadata()?;
    let path = view.source_path()?;
    let version = target_version.map_or(SourceVersion::Current, |id| SourceVersion::Id(id.to_owned()));
    if let Some(identity) = current_anchor {
        if version != SourceVersion::Current {
            return Err(StorageError::TargetPublicationChanged { path, source: None });
        }
        if let Err(source) = plan
            .apply_bound_directory(metadata.as_ref(), &path, identity, cancel.clone())
            .await
        {
            return if source.kind() != ApplicationFailureKind::Cancelled
                && matches!(source.storage_error(), Some(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::Conflict)
            {
                Err(StorageError::TargetPublicationChanged {
                    path,
                    source: Some(Box::new(source.into())),
                })
            } else {
                Err(source.into())
            };
        }
    } else {
        plan.apply(metadata.as_ref(), &path, &version, cancel.clone()).await?;
    }
    match plan
        .verify_published(storage, &path, &version, None, current_anchor, cancel)
        .await
    {
        Err(source) if current_anchor.is_some() && verification_conflict(&source) => {
            Err(StorageError::TargetPublicationChanged {
                path,
                source: Some(Box::new(source.into())),
            })
        }
        result => result.map_err(StorageError::from),
    }
}

fn verification_conflict(error: &MetadataVerificationError) -> bool {
    match error {
        MetadataVerificationError::VersionChanged { .. } => true,
        MetadataVerificationError::Read(StorageRoleFailure::Entry(error)) => error.class() == FailureClass::Conflict,
        _ => false,
    }
}

#[cfg(any(feature = "remote", test))]
pub(crate) async fn apply_acl(storage: &Storage, value: &Path, acl: AclMetadata) -> Result<()> {
    let target = storage.staged_destination()?.copied_metadata_target();
    let acl_target = match target.map(|v| v.acl) {
        Some(CopiedAclTarget::Encoding(encoding)) => AclTarget::Encoding(encoding),
        _ => AclTarget::Unsupported,
    };
    let observations = MetadataObservations::new(
        MetadataObservation::Value {
            value: acl,
            provenance: MetadataProvenance::AdditionalCall,
        },
        MetadataObservation::NotRequested,
        MetadataObservation::NotRequested,
        MetadataObservation::NotRequested,
        MetadataObservation::NotRequested,
    )?;
    let plan = compile_copied_metadata_plan(
        &MetadataPlanRequest {
            observations: &observations,
            target: MetadataTarget {
                acl: acl_target,
                xattrs: ValueTarget::NotApplicable,
                tags: ValueTarget::NotApplicable,
                ownership_mode: OwnershipTarget::NotApplicable,
                timestamps: TimestampTargetCapability::NotApplicable,
            },
            policies: MetadataPolicies::default().with_acl(MetadataPolicy::BestEffort),
            principal_mapper: None,
        },
        None,
        false,
        true,
        EntryKind::File,
    )
    .map_err(StorageError::from)?;
    plan.apply(
        &*storage.metadata()?,
        &path(value)?,
        &SourceVersion::Current,
        CancellationToken::new(),
    )
    .await
    .map_err(StorageError::from)?;
    Ok(())
}

#[cfg(feature = "remote")]
pub(crate) async fn observe_acl(storage: &Storage, value: &Path) -> Result<Option<AclMetadata>> {
    let facts = storage
        .metadata()?
        .observe(
            &path(value)?,
            ObservationPlan::default().with_acl(ObservationMode::BestEffort),
        )
        .await?;
    let parts: MetadataObservationParts = facts.into();
    Ok(match parts.acl {
        MetadataObservation::Value { value, .. } => Some(value),
        _ => None,
    })
}
