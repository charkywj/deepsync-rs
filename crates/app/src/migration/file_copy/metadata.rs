//! 从已捕获的原生观察编译复制元数据计划。
use super::namespace::{read_only, stat_fresh};
use crate::error::storage::{Result, StorageError, operation};
#[cfg(test)]
use crate::observed_fixtures::file_without_numeric_owner;
use crate::storage_factory::path;
use data_mover::model::*;
use data_mover::storage::{
    CopiedAclTarget, InlineOwnership, MetadataMutation, SourceDescriptor, Storage, StorageRoleFailure,
};
use data_mover::transfer::DirectPatchError;
use std::path::Path;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use data_mover::{
    metadata::{
        AclTarget, ApplicationFailureKind, MetadataPlan, MetadataPlanRequest, MetadataPolicies, MetadataPolicy,
        MetadataTarget, MetadataVerificationError, OwnershipTarget, RefusalCause, RefusalSide, SemanticLoss,
        TimestampTarget, TimestampTargetCapability, ValueTarget, compile_copied_metadata_plan,
    },
    storage::{CopiedOwnershipTarget, CopiedTimestampTarget, CopiedValueTarget},
};
use task_model::ObservedEntryExt;
use task_model::observation::ObservedView;

#[derive(Clone, Copy)]
pub(crate) enum MetadataUse {
    Publication,
    RemoteTransfer,
    SourceCleanup,
}

/// 数字属主明确不可用且无法组成数字对时，独立采集的真实 mode 仍可复制。
fn has_unmapped_mode(entry: ObservedView<'_>) -> bool {
    matches!(entry.metadata().ownership_mode(), MetadataObservation::Unsupported)
        && entry.mode().is_some()
        && entry.uid().zip(entry.gid()).is_none()
}

/// 列表中属主及权限一致的候选项。NFS 未映射条目跳过前还需点查。
#[cfg(any(feature = "remote", test))]
pub(crate) fn listed_ownership_matches(src: &ObservedEntry, dest: &ObservedEntry) -> bool {
    if src.kind() == EntryKind::File && matches!(src.metadata().ownership_mode(), MetadataObservation::Unsupported) {
        if src.backend_kind() == BackendKind::Nfs && src.get_mode().is_none() {
            return false;
        }
        if let Some(mode) = src.get_mode()
            && (!has_unmapped_mode(ObservedView {
                entry: src,
                version_index: None,
            }) || dest.get_mode() != Some(without_unowned_set_id(mode, false, false, false)))
        {
            return false;
        }
    }
    src.metadata().ownership_mode() == dest.metadata().ownership_mode()
}

/// NFS 目录列举可能屏蔽未映射的 set-id 位，不能仅凭列表决定跳过或重写权限。
#[cfg(any(feature = "remote", test))]
pub(crate) fn needs_mode_confirmation(listed: &ObservedEntry) -> bool {
    listed.kind() == EntryKind::File
        && listed.backend_kind() == BackendKind::Nfs
        && matches!(listed.metadata().ownership_mode(), MetadataObservation::Unsupported)
}

#[cfg(any(feature = "remote", test))]
pub(crate) async fn confirm_listed_mode(storage: &Storage, listed: &ObservedEntry) -> Result<bool> {
    let ns = storage.namespace()?;
    let current = stat_fresh(ns.as_ref(), listed.path(), None).await?;
    checked_mode_matches(listed, &current)
}

#[cfg(any(feature = "remote", test))]
fn checked_mode_matches(listed: &ObservedEntry, current: &SourceDescriptor) -> Result<bool> {
    if current.kind != listed.kind()
        || current.source_identity.identity_key() != listed.source_identity().identity_key()
        || current.size != listed.size()
        || listed.modified().is_some_and(|mtime| !has_mtime(current, mtime))
    {
        return Err(StorageError::TargetPublicationChanged {
            path: listed.path().clone(),
            source: None,
        });
    }
    Ok(current
        .permissions
        .as_ref()
        .and_then(|facts| facts.mode)
        .is_some_and(|mode| Some(mode) == listed.get_mode()))
}

/// 远端成功写入权限后，仍需确认 NFS 身份映射及独立权限位。
#[cfg(any(feature = "remote", test))]
pub(crate) fn requires_ownership_readback(
    plan: &MetadataPlan, destination: BackendKind, entry: ObservedView<'_>,
) -> bool {
    plan.carries_mode()
        && (destination == BackendKind::Nfs
            || entry.entry.backend_kind() == BackendKind::Nfs
            || has_unmapped_mode(entry))
}

/// 从已捕获的值编译计划；不回读源端，也不修改最终路径。
pub(crate) fn copied_metadata_plan(
    destination: &Storage, entry: ObservedView<'_>, purpose: MetadataUse,
) -> Result<MetadataPlan> {
    if !matches!(purpose, MetadataUse::RemoteTransfer) {
        let failures: Vec<_> = entry.metadata().failures().collect();
        if !failures.is_empty() {
            return Err(StorageError::SourceMetadataAcquisitionFailed {
                path: entry.source_path()?,
                version: entry.version().map(|_| entry.version_id().to_owned()),
                failures,
            });
        }
    }
    // 内容回读和读取链接原值都可能更新 atime，且链接只写 mtime。删源前仍复核 mtime。
    let accessed = !matches!(purpose, MetadataUse::SourceCleanup)
        || !matches!(entry.entry.kind(), EntryKind::File | EntryKind::Symlink);
    let staged = destination.staged_destination()?;
    let target = staged.copied_metadata_target();
    let ownership = entry.metadata().ownership_mode().value();
    let mode = entry.mode().map(|mode| mode & 0o7777);
    let mode_only = has_unmapped_mode(entry);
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
            accessed,
            modified: true,
            created: false,
        }),
        _ => TimestampTargetCapability::Unsupported,
    };
    let policies = MetadataPolicies::default()
        .with_acl(
            if !matches!(target.map(|target| target.acl), Some(CopiedAclTarget::Encoding(_)))
                || matches!(
                    entry.metadata().acl(),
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
                    entry.metadata().xattrs(),
                    MetadataObservation::NotRequested | MetadataObservation::NotApplicable
                )
            {
                MetadataPolicy::Omit
            } else {
                MetadataPolicy::RequireExact
            },
        )
        .with_ownership_mode(
            // 允许复制独立权限位，不以这项有损映射授权删除源文件。
            if (!mode_only || matches!(purpose, MetadataUse::SourceCleanup))
                && !matches!(
                    entry.metadata().ownership_mode(),
                    MetadataObservation::NotRequested | MetadataObservation::NotApplicable
                )
                && matches!(
                    target.map(|target| target.ownership),
                    Some(CopiedOwnershipTarget::Numeric)
                )
            {
                MetadataPolicy::RequireExact
            } else if ownership.is_none() && mode.is_none() {
                MetadataPolicy::BestEffort
            } else {
                MetadataPolicy::AllowKnownLoss
            },
        )
        .with_timestamps(
            if entry.metadata().timestamps().value().is_some()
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
                    entry.metadata().tags(),
                    MetadataObservation::NotRequested | MetadataObservation::NotApplicable
                )
            {
                MetadataPolicy::Omit
            } else {
                MetadataPolicy::RequireExact
            },
        );
    let plan = compile_copied_metadata_plan(
        &MetadataPlanRequest {
            observations: entry.metadata(),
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
        mode_only && entry.entry.backend_kind() == BackendKind::Nfs,
        true,
        entry.entry.kind(),
    )
    .map_err(|error| ownership_error(error.into(), destination.kind(), entry))?;
    if mode_only
        && !matches!(purpose, MetadataUse::SourceCleanup)
        && let Some((_, loss)) = plan
            .loss_report()
            .losses()
            .iter()
            .find(|(family, _)| *family == MetadataFamily::OwnershipMode)
    {
        warn!(
            path = %entry.entry.path(), source = ?entry.entry.backend_kind(), target = ?destination.kind(),
            uid = ?entry.uid(), gid = ?entry.gid(), mode = ?mode, loss = ?loss,
            "源端无法提供完整数字 UID/GID，复制计划不设置目标属主和属组"
        );
    }
    Ok(plan)
}

/// 在仍持有源快照的元数据操作边界补充诊断，保留原始错误和数据发布证据。
pub(crate) fn ownership_error(error: StorageError, target: BackendKind, entry: ObservedView<'_>) -> StorageError {
    if target != BackendKind::Nfs {
        return error;
    }
    let family = MetadataFamily::OwnershipMode;
    let action = match &error {
        StorageError::MetadataVerification(MetadataVerificationError::Mismatch {
            families,
            observation_failures,
            ..
        }) if families.contains(&family) && !observation_failures.iter().any(|failure| failure.family == family) => {
            "回读不匹配"
        }
        StorageError::MetadataPlan(failure)
            if failure.family() == family
                && has_unmapped_mode(entry)
                && matches!(
                    failure.cause(),
                    RefusalCause::LossRejected(
                        SemanticLoss::OwnerAndGroupUnmapped | SemanticLoss::OwnerAndGroupDropped
                    )
                ) =>
        {
            return StorageError::NfsOwnership {
                context: format!(
                    "源端 {:?} 无法还原完整数字 UID/GID，目标端 NFS 无法确认属主与属组一致，禁止删源",
                    entry.entry.backend_kind()
                ),
                source: Box::new(error),
            };
        }
        StorageError::MetadataPlan(failure)
            if failure.family() == family && failure.cause().side() == RefusalSide::Destination =>
        {
            "无法制定属主和权限复制计划"
        }
        other => {
            let failure = match other {
                StorageError::MetadataApplication(failure)
                | StorageError::DirectPatch(DirectPatchError::Metadata(failure)) => Some(failure),
                StorageError::Transfer(failure) => failure.metadata_failure(),
                _ => None,
            };
            if !failure.is_some_and(|failure| {
                failure
                    .failures()
                    .iter()
                    .any(|item| item.family() == family && item.kind() == ApplicationFailureKind::Refused)
            }) {
                return error;
            }
            "拒绝写入"
        }
    };
    let source = entry.entry.backend_kind();
    let context = match (entry.uid(), entry.gid(), entry.mode()) {
        (Some(uid), Some(gid), Some(mode)) => format!(
            "源端 {source:?} 要求 UID={uid} GID={gid} mode={:04o}，目标端 NFS {action}，请检查写权限、权限位及 owner/owner_group 能否映射回原数字 ID",
            mode & 0o7777
        ),
        (_, _, Some(mode)) => format!(
            "源端 {source:?} 仅复制权限位，原始 mode={:04o}，目标端 NFS {action}，请检查 OwnershipMode 权限位和写权限",
            mode & 0o7777
        ),
        _ => format!("源端 {source:?} 缺少权限位，目标端 NFS {action}，请检查 OwnershipMode"),
    };
    StorageError::NfsOwnership {
        context,
        source: Box::new(error),
    }
}

fn aligned_mtime(nanos: i128, precision: TimePrecision) -> Result<StorageTimestamp> {
    let value = nanos
        .checked_sub(nanos.rem_euclid(precision.quantum_nanos()))
        .ok_or_else(|| operation("timestamp out of range at destination precision"))?;
    Ok(StorageTimestamp::new(value, precision)?)
}

#[test]
fn nfs_skip_checks_unmasked_permissions_on_the_listed_file() -> Result<()> {
    let listed = file_without_numeric_owner(BackendKind::Nfs, Some(0o640), MetadataObservation::Unsupported);
    assert!(needs_mode_confirmation(&listed));
    let mut current = SourceDescriptor::new(
        listed.path().clone(),
        listed.kind(),
        listed.size(),
        listed.source_identity().clone(),
    );
    current.inline_timestamps = listed.metadata().timestamps().value().copied();
    current.inline_mode = Some(0o640);
    assert!(!checked_mode_matches(&listed, &current)?);
    for (mode, skip) in [(0o640, true), (0o6640, false), (0o600, false)] {
        current.permissions = Some(Box::new(PermissionFacts {
            owner: None,
            group: None,
            mode: Some(mode),
        }));
        assert_eq!(checked_mode_matches(&listed, &current)?, skip);
    }
    current.size = Some(4);
    assert!(matches!(
        checked_mode_matches(&listed, &current),
        Err(StorageError::TargetPublicationChanged { .. })
    ));
    Ok(())
}

#[test]
fn link_mtime_matches_destination_ticks() -> Result<()> {
    let precision = TimePrecision::HundredNanoseconds;
    assert_eq!(aligned_mtime(123_456_789, precision)?.unix_nanos(), 123_456_700);
    assert_eq!(aligned_mtime(-1, precision)?.unix_nanos(), -100);
    assert_eq!(aligned_mtime(100, precision)?.unix_nanos(), 100);
    assert_eq!(aligned_mtime(101, TimePrecision::Nanoseconds)?.unix_nanos(), 101);
    assert!(aligned_mtime(i128::MIN, precision).is_err());
    Ok(())
}

pub(crate) async fn set_metadata(
    storage: &Storage, value: &Path, mtime: Option<i64>, uid: Option<u32>, gid: Option<u32>, mode: Option<u32>,
    cancel: CancellationToken,
) -> Result<()> {
    let destination = storage.staged_destination()?;
    let capabilities = destination
        .copied_metadata_target()
        .ok_or_else(|| operation("destination does not advertise copied metadata support"))?;
    let metadata = storage.metadata()?;
    let p = path(value)?;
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
        && let Some(value) = mtime
    {
        metadata
            .apply(
                &p,
                MetadataMutation::Timestamps(TimestampMetadata {
                    accessed: None,
                    modified: Some(aligned_mtime(i128::from(value), precision)?),
                    created: None,
                }),
                cancel,
            )
            .await?;
    }
    Ok(())
}

fn has_mtime(entry: &SourceDescriptor, expected: StorageTimestamp) -> bool {
    entry
        .inline_timestamps()
        .and_then(|t| t.modified)
        .is_some_and(|time| time.unix_nanos() == expected.unix_nanos())
}

/// 迁移和校验只提交要更新的字段。软链接不请求 chmod，绑定后端处理组合参数里的 mode。
/// 即使字段相同，迁移仍用空批次核验身份。调用方负责复核名称、原值和属性。
pub(crate) async fn apply_link_metadata(
    storage: &Storage, path: &StoragePath, expected: EntryIdentityKey, owner: Option<(u32, u32)>,
    modified: Option<StorageTimestamp>, cancel: &CancellationToken,
) -> Result<()> {
    let mut mutations = Vec::new();
    if let Some((uid, gid)) = owner {
        mutations.push(MetadataMutation::NumericOwnership(OwnershipMode {
            uid,
            gid,
            mode: 0o777,
        }));
    }
    if modified.is_some() {
        mutations.push(MetadataMutation::Timestamps(TimestampMetadata {
            accessed: None,
            modified,
            created: None,
        }));
    }
    storage
        .metadata()?
        .apply_bound_entry(EntryKind::Symlink, path, expected, mutations, cancel.clone())
        .await
        .map_err(|failure| match failure.error {
            None => StorageError::Cancelled,
            Some(error) => StorageError::LinkMetadataWrite {
                path: path.clone(),
                completed: failure.completed,
                unconfirmed: failure.write_unconfirmed,
                source: error,
            },
        })?;
    Ok(())
}

pub(super) async fn update_link(
    storage: &Storage, entry: &ObservedEntry, target: &SourceDescriptor, cancel: &CancellationToken,
) -> Result<()> {
    let path = entry.path();
    let changed = || StorageError::TargetPublicationChanged {
        path: path.clone(),
        source: None,
    };
    let ns = storage.namespace()?;
    if target.kind != EntryKind::Symlink
        || Some(&read_only(Some(cancel), ns.read_link(path)).await?) != entry.symlink_target()
    {
        return Err(changed());
    }
    let owner = entry.get_uid().zip(entry.get_gid());
    let owner_change = owner.filter(|&(uid, gid)| {
        !matches!(target.inline_ownership, Some(InlineOwnership::Known(value)) if (value.uid, value.gid) == (uid, gid))
    });
    // 更新与回读必须使用同一个目标可表示的值，尤其是负时间和跨协议精度损失。
    let expected = match entry.modified() {
        Some(time) => match storage
            .staged_destination()?
            .copied_metadata_target()
            .map(|target| target.timestamps)
        {
            Some(CopiedTimestampTarget::Stored(precision)) => Some(aligned_mtime(time.unix_nanos(), precision)?),
            _ => Some(time),
        },
        None => None,
    };
    let modified = expected.filter(|time| !has_mtime(target, *time));
    let identity = target.source_identity.identity_key();
    apply_link_metadata(storage, path, identity, owner_change, modified, cancel).await?;
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled);
    }
    let current = stat_fresh(ns.as_ref(), path, Some(cancel)).await?;
    if current.kind != EntryKind::Symlink
        || current.source_identity.identity_key() != identity
        || Some(&read_only(Some(cancel), ns.read_link(path)).await?) != entry.symlink_target()
        || expected.is_some_and(|time| !has_mtime(&current, time))
    {
        return Err(changed());
    }
    if let Some((uid, gid)) = owner {
        let permissions = read_only(Some(cancel), storage.metadata()?.permissions(&current)).await?;
        if permissions.owner != Some(PrincipalIdentity::Numeric(uid))
            || permissions.group != Some(PrincipalIdentity::Numeric(gid))
        {
            return Err(changed());
        }
    }
    Ok(())
}

pub(crate) async fn set_entry_metadata(
    storage: &Storage, entry: &ObservedEntry, cancel: Option<CancellationToken>,
) -> Result<()> {
    if entry.kind() == EntryKind::Symlink {
        let cancel = cancel.unwrap_or_default();
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        let namespace = storage.namespace()?;
        let target = stat_fresh(namespace.as_ref(), entry.path(), Some(&cancel)).await?;
        return update_link(storage, entry, &target, &cancel).await;
    }
    let view = ObservedView {
        entry,
        version_index: entry
            .history()
            .and_then(|history| history.records().iter().position(|record| record.is_latest())),
    }
    .payload();
    set_item_metadata(storage, view, None, None, cancel).await.map(|_| ())
}

pub(crate) async fn set_item_metadata(
    storage: &Storage, view: ObservedView<'_>, target_version: Option<&str>, current_anchor: Option<EntryIdentityKey>,
    cancel: Option<CancellationToken>,
) -> Result<SourceDescriptor> {
    let plan = copied_metadata_plan(storage, view, MetadataUse::Publication)?;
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
                Err(ownership_error(source.into(), storage.kind(), view))
            };
        }
    } else {
        plan.apply(metadata.as_ref(), &path, &version, cancel.clone())
            .await
            .map_err(|error| ownership_error(error.into(), storage.kind(), view))?;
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
        result => result.map_err(|error| ownership_error(error.into(), storage.kind(), view)),
    }
}

fn verification_conflict(error: &MetadataVerificationError) -> bool {
    match error {
        MetadataVerificationError::VersionChanged { .. } => true,
        MetadataVerificationError::Read(StorageRoleFailure::Entry(error)) => error.class() == FailureClass::Conflict,
        _ => false,
    }
}
