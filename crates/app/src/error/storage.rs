use crate::storage_factory::StorageRole;
use std::{iter, time::Duration};

use data_mover::error::StorageError as NativeStorageError;
use data_mover::integrity::{IntegrityIgnored, IntegritySide as NativeIntegritySide};
use data_mover::metadata::MetadataVerificationError;
use data_mover::model::MetadataFamily;
use data_mover::model::MetadataObservationFailure;
use data_mover::qos::SourceQosSetupError;
use data_mover::storage::EntryObservationFailure;
use task_model::{TaskModelError, diagnostics::safe_diagnostic_text};
use tokio::task::JoinError;

use crate::integrity_check::{MismatchDataField, MismatchMetaField};
use data_mover::traversal::RemoteScanFailure;
use data_mover::{
    metadata::{ApplicationFailureKind, MetadataApplicationFailure, MetadataPlanError},
    model::{BackendKind, EntryOperationFailure, FailureClass, ModelValueError, StoragePath, Transience},
    probes::ProbeFailure,
    storage::{
        BackendConnectError, CapabilityUnavailable, CreateDirectoryAllFailure, DeleteTreeCompletion,
        DeleteTreeTerminalFailure, NamespaceReadFailure, PurgeFailure, StorageRoleFailure,
    },
    tar_pack::TarFailure,
    transfer::{DirectPatchError, TransferFailure, TransferOutcome, TransferPhase, TransferSide, TransferValueError},
    traversal::{
        FailureScope, ObservationFailure, ScanSetupError, TraversalConfigurationError, TraversalTerminalFailure,
    },
};
use task_model::TransferMode;
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error(transparent)]
    NamespaceRead(#[from] NamespaceReadFailure),
    #[error(transparent)]
    MetadataVerification(#[from] MetadataVerificationError),
    #[error("{context}。{source}")]
    NfsOwnership {
        context: String,
        #[source]
        source: Box<StorageError>,
    },
    #[error("软链接原值与扫描记录不一致: {path}")]
    SymlinkTargetChanged { path: StoragePath },
    #[error("目标发布状态与复制结果不一致，禁止删源: {path}")]
    TargetPublicationChanged {
        path: StoragePath,
        #[source]
        source: Option<Box<StorageError>>,
    },
    #[error("目标端持久化确认失败，保留源端: {path}: {source}; {}", role_diagnostic(.source))]
    TargetPersistenceUnconfirmed {
        path: StoragePath,
        #[source]
        source: StorageRoleFailure,
    },
    #[error("删源前数据全量校验未完成，保留源端: {path}, side={side:?}: {source}; {}", role_diagnostic(.source))]
    SourceCleanupContentUnverified {
        path: StoragePath,
        side: NativeIntegritySide,
        #[source]
        source: StorageRoleFailure,
    },
    #[error("无法解析配置的源根，保留镜像目标 {path}，{source}")]
    MirrorRootResolution {
        path: StoragePath,
        #[source]
        source: std::io::Error,
    },
    #[error("源根绑定无法确认，保留镜像目标 {path}，原因：{}", .source.as_ref().map_or_else(|| "源根缺失、已变化或不支持绑定核验".into(), ToString::to_string))]
    MirrorRootUnconfirmed {
        path: StoragePath,
        #[source]
        source: Option<NamespaceReadFailure>,
    },
    #[error("镜像清理中断，目标删除未确认 {path}，{source}")]
    TargetPurgeInterrupted {
        path: StoragePath,
        #[source]
        source: PurgeFailure,
    },
    #[error("源端受保护清理失败，保留未确认删除的源项: {path}: {source}; {}", role_diagnostic(.source.source.as_ref()))]
    SourcePurgeRefused {
        path: StoragePath,
        #[source]
        source: PurgeFailure,
    },
    #[error("复制后源端元数据发生变化，保留源端: {path}, families={families:?}")]
    SourceMetadataChanged {
        path: StoragePath,
        families: Vec<MetadataFamily>,
    },
    #[error("源端元数据获取失败，禁止删源: {path} version={version:?}, failures={failures:?}")]
    SourceMetadataAcquisitionFailed {
        path: StoragePath,
        version: Option<String>,
        failures: Vec<MetadataObservationFailure>,
    },
    #[error("复制失败: {data}; 元数据处理同时失败: {metadata}")]
    TransferAndMetadata {
        #[source]
        data: Box<StorageError>,
        metadata: Box<StorageError>,
    },
    #[error("数据已发布，但元数据未就绪，禁止删源: {source}")]
    PublishedDataMetadata {
        data: Box<TransferOutcome>,
        #[source]
        source: Box<StorageError>,
    },
    #[error("缺少实际目标版本映射，保留数据且不重新发布旧版本: {path} source_version={source_version}")]
    TargetVersionUnconfirmed { path: StoragePath, source_version: String },
    #[error(
        "历史数据发布结果未确认，保留所有源和目标版本，禁止重放旧数据及继续发布后续版本: {path} source_version={source_version}"
    )]
    HistoricalPublicationUnconfirmed { path: StoragePath, source_version: String },
    #[error("历史整体就绪未确认，保留源历史: {path}: {reason}")]
    HistoryCleanupUnconfirmed { path: StoragePath, reason: &'static str },
    #[error("历史删源核验失败，保留源历史: {path} source_version={version} target_version={target_version:?} phase={phase}: {source}; {}", history_diagnostic(.source))]
    HistoryCleanupVerification {
        path: StoragePath,
        version: String,
        target_version: Option<String>,
        phase: &'static str,
        #[source]
        source: Box<StorageError>,
    },
    #[error("源端版本永久清理不可用，已保留所有历史: {path}")]
    PermanentVersionCleanupUnavailable { path: StoragePath },
    #[error("无法重新确认版本化源的当前对象，不能认定全部历史已删除，保留源历史: {path}")]
    SourceHistoryCurrentUnconfirmed { path: StoragePath },
    #[error("目录标记对象的目标就绪核验尚未接通，保留源对象: {path}")]
    DirectoryMarkerCleanupUnavailable { path: StoragePath },
    #[error(transparent)]
    Observation(EntryObservationFailure),
    #[error("incomplete object history")]
    IncompleteHistory,
    #[error(transparent)]
    TaskModel(#[from] TaskModelError),
    #[error(transparent)]
    ScanSetup(#[from] ScanSetupError),
    #[error(transparent)]
    RemoteScan(#[from] Box<RemoteScanFailure>),
    #[error("源端扫描恢复失败。首次故障 {first}。最终原因 {source}{diagnostic}",
        diagnostic = traversal_diagnostic_suffix(.source))]
    RemoteScanRecovery {
        first: Box<RemoteScanFailure>,
        #[source]
        source: TraversalTerminalFailure,
    },
    #[error("{backend:?} backend does not support {mode:?} transfer mode: {reason}")]
    UnsupportedTransferMode {
        backend: BackendKind,
        mode: TransferMode,
        reason: &'static str,
    },
    #[error(transparent)]
    DirectPatch(#[from] DirectPatchError),
    #[error(transparent)]
    Upstream(#[from] NativeStorageError),
    #[error("Storage operation error: {0}")]
    OperationError(String),
    #[error("Configuration error: {0}")]
    ConfigError(String),
    #[error("Invalid path: {0}")]
    InvalidPath(String),
    #[error("File not found: {0}")]
    FileNotFound(String),
    #[error("Directory not found: {0}")]
    DirectoryNotFound(String),
    #[error("transfer cancelled by caller")]
    Cancelled,
    #[error("Integrity check missing entry: {path}, side={side:?}")]
    IntegrityMissing {
        path: StoragePath,
        side: NativeIntegritySide,
    },
    #[error("Integrity check failed: {path}, side={side:?}: {source}; {}", safe_diagnostic_text(role_diagnostic(.source)))]
    IntegrityComparison {
        path: StoragePath,
        side: NativeIntegritySide,
        #[source]
        source: StorageRoleFailure,
    },
    #[error("无法读取软链接原值 {path}, side={side:?}: {source}")]
    IntegrityLinkRead {
        path: StoragePath,
        side: NativeIntegritySide,
        #[source]
        source: Box<StorageError>,
    },
    #[error("写入软链接自身属性失败 {path}，已确认 {completed} 项，结果未知 {unconfirmed}，{source}，{}", role_diagnostic(.source))]
    LinkMetadataWrite {
        path: StoragePath,
        completed: usize,
        unconfirmed: bool,
        #[source]
        source: StorageRoleFailure,
    },
    #[error("软链接观察缺失、身份变化或编码不可比 {path}, side={side:?}")]
    IntegrityLinkUnavailable {
        path: StoragePath,
        side: NativeIntegritySide,
    },
    #[error("Data mismatch: {0:?}")]
    MismatchData(Vec<MismatchDataField>),
    #[error("Metadata mismatch: {0:?}")]
    MismatchMeta(Vec<MismatchMetaField>),
    #[error("Cannot verify repaired metadata: {path}, field={field:?}")]
    IntegrityMetadataUnverified { path: StoragePath, field: IntegrityIgnored },
    #[error("Data mismatch: {data:?}, metadata mismatch: {metadata:?}")]
    MismatchDataAndMeta {
        data: Vec<MismatchDataField>,
        metadata: Vec<MismatchMetaField>,
    },
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    #[error(transparent)]
    TaskJoinError(#[from] JoinError),
    #[error("stream producer failed: {source}; preceding stream failure: {preceding}")]
    StreamProducerFailed {
        #[source]
        source: JoinError,
        preceding: Box<StorageError>,
    },
    #[error("{0}; {diagnostic}", diagnostic = safe_diagnostic_text(role_diagnostic(.0)))]
    Role(#[from] StorageRoleFailure),
    #[error(transparent)]
    MetadataPlan(#[from] MetadataPlanError),
    #[error(transparent)]
    SourceQos(#[from] SourceQosSetupError),
    #[error(transparent)]
    ModelValue(#[from] ModelValueError),
    #[error(transparent)]
    Capability(#[from] CapabilityUnavailable),
    #[error(transparent)]
    BackendConnect(#[from] BackendConnectError),
    #[error("{role:?} {backend:?} storage open timed out after {limit:?}")]
    StorageOpenTimeout {
        role: StorageRole,
        backend: BackendKind,
        limit: Duration,
    },
    #[error(transparent)]
    TransferValue(#[from] TransferValueError),
    #[error("{0}{diagnostic}", diagnostic = traversal_diagnostic_suffix(.0))]
    Traversal(#[from] TraversalTerminalFailure),
    #[error(transparent)]
    TraversalConfiguration(#[from] TraversalConfigurationError),
    #[error("Scan failed at {path} ({scope:?}, delivered={delivered:?}): {source}; {}", safe_diagnostic_text(.source.diagnostic()))]
    TraversalEntry {
        path: StoragePath,
        scope: FailureScope,
        delivered: Option<u64>,
        #[source]
        source: Box<EntryOperationFailure>,
    },
    #[error("Scan observation failed: {0:?}")]
    TraversalObservation(Box<ObservationFailure>),
    #[error(transparent)]
    DeleteTraversal(#[from] DeleteTreeTerminalFailure),
    #[error("删除未完成，已确认 {} 项、{} 目录、{} 失败。{source}{}", .confirmed.deleted_entries,
        .confirmed.deleted_directories, .confirmed.entry_failures,
        .additional.as_ref().map_or_else(String::new, |e| format!("。会话收尾失败 {e}")))]
    DeleteIncomplete {
        confirmed: DeleteTreeCompletion,
        #[source]
        source: Box<StorageError>,
        additional: Option<Box<StorageError>>,
    },
    #[error("删除会话回执与逐项结果不一致，收到 {0:?}")]
    DeleteReceiptMismatch(DeleteTreeCompletion),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Probe(#[from] ProbeFailure),
    #[error(transparent)]
    CreateDirectory(#[from] CreateDirectoryAllFailure),
    #[error(transparent)]
    MetadataApplication(#[from] MetadataApplicationFailure),
    #[error(transparent)]
    IntegerConversion(#[from] std::num::TryFromIntError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error(transparent)]
    Transfer(Box<TransferFailure>),
    #[error(transparent)]
    Archive(Box<TarFailure>),
}
// 在途写入取消可能已生效。只有后端能排除未知结果时，才能归档为正常取消。
fn failure_evidence(cause: &StorageRoleFailure) -> (FailureClass, Transience) {
    match cause {
        StorageRoleFailure::Entry(error) => (error.class(), error.transience()),
        StorageRoleFailure::Session(error) => (error.class(), error.transience()),
    }
}

fn confirmed_write_cancellation(cause: &StorageRoleFailure) -> bool {
    let (class, evidence) = failure_evidence(cause);
    class == FailureClass::Cancelled && evidence != Transience::Unknown
}

impl StorageError {
    pub(crate) fn purge_result_unknown(&self) -> bool {
        let (Self::SourcePurgeRefused { source, .. } | Self::TargetPurgeInterrupted { source, .. }) = self else {
            return false;
        };
        iter::once(source.source.as_ref())
            .chain(source.additional.iter().map(|(_, cause)| cause))
            .any(|cause| {
                let (class, evidence) = failure_evidence(cause);
                evidence == Transience::Unknown || matches!(class, FailureClass::Connectivity | FailureClass::Timeout)
            })
    }

    pub(crate) fn published_data(&self) -> Option<&TransferOutcome> {
        match self {
            Self::PublishedDataMetadata { data, .. } => Some(data),
            Self::NfsOwnership { source, .. } => source.published_data(),
            Self::Transfer(error) => error.published_data(),
            Self::TransferAndMetadata { data, .. } => data.published_data(),
            _ => None,
        }
    }
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::FileNotFound(_) | Self::DirectoryNotFound(_))
            || matches!(
                self,
                Self::IntegrityMissing {
                    side: NativeIntegritySide::Destination,
                    ..
                }
            )
            || matches!(self, Self::Role(StorageRoleFailure::Entry(error))
                | Self::IntegrityComparison { side: NativeIntegritySide::Destination, source: StorageRoleFailure::Entry(error), .. }
                if error.class() == FailureClass::NotFound)
    }
    pub fn is_cancelled(&self) -> bool {
        if let Self::NfsOwnership { source, .. } = self {
            return source.is_cancelled();
        }
        if let Self::Transfer(failure) = self {
            // 仅认领明确的源端读取消。目标发布、检查点或清理有疑问时保留传输失败。
            return failure.phase() == TransferPhase::Transfer
                && failure.side() == TransferSide::Source
                && failure.cleanup_failure().is_none()
                && failure.metadata_failure().is_none()
                && matches!(
                    std::error::Error::source(failure.as_ref()).and_then(|e| e.downcast_ref::<StorageRoleFailure>()),
                    Some(StorageRoleFailure::Entry(cause)) if cause.class() == FailureClass::Cancelled
                );
        }
        if let Self::DeleteIncomplete { source, additional, .. } = self {
            return source.is_cancelled() && additional.as_deref().is_none_or(Self::is_cancelled);
        }
        if let Self::MetadataApplication(error) = self {
            // 取消令牌也会使当前类别标为取消；逐项核对存储证据，保留并发拒绝和此前的故障。
            return error.failures().iter().all(|failure| {
                failure.kind() == ApplicationFailureKind::Cancelled
                    && failure.storage_error().is_none_or(confirmed_write_cancellation)
            });
        }
        matches!(
            self,
            Self::Cancelled | Self::MetadataVerification(MetadataVerificationError::Cancelled)
        ) || matches!(
            self,
            Self::NamespaceRead(NamespaceReadFailure::Cancelled { .. })
                | Self::MirrorRootUnconfirmed {
                    source: Some(NamespaceReadFailure::Cancelled { .. }),
                    ..
                }
        ) || matches!(self,
                Self::Role(StorageRoleFailure::Entry(error))
                | Self::LinkMetadataWrite { source: StorageRoleFailure::Entry(error), unconfirmed: false, .. }
                | Self::TargetPersistenceUnconfirmed { source: StorageRoleFailure::Entry(error), .. }
                if error.class() == FailureClass::Cancelled && error.transience() != Transience::Unknown)
            || matches!(self,
                Self::IntegrityComparison { source: StorageRoleFailure::Entry(error), .. }
                | Self::SourceCleanupContentUnverified { source: StorageRoleFailure::Entry(error), .. }
                if error.class() == FailureClass::Cancelled)
            || matches!(self,
                Self::IntegrityComparison { source: StorageRoleFailure::Session(error), .. }
                | Self::SourceCleanupContentUnverified { source: StorageRoleFailure::Session(error), .. }
                if error.class() == FailureClass::Cancelled)
            || matches!(self, Self::SourcePurgeRefused { source, .. } | Self::TargetPurgeInterrupted { source, .. } if
            iter::once(source.source.as_ref()).chain(source.additional.iter().map(|(_, cause)| cause))
            .all(confirmed_write_cancellation))
            || matches!(self, Self::HistoryCleanupVerification { source, .. } | Self::IntegrityLinkRead { source, .. } if source.is_cancelled())
            || matches!(self, Self::DirectPatch(error) if error.is_cancelled())
    }
}
impl From<TransferFailure> for StorageError {
    fn from(value: TransferFailure) -> Self {
        Self::Transfer(Box::new(value))
    }
}
// role 的 Display 只展示类别；这里显式选用契约已脱敏的诊断供任务日志及 callback 使用。
fn history_diagnostic(error: &StorageError) -> &str {
    match error {
        StorageError::TargetPersistenceUnconfirmed { source: cause, .. }
        | StorageError::SourceCleanupContentUnverified { source: cause, .. }
        | StorageError::MetadataVerification(MetadataVerificationError::Read(cause)) => role_diagnostic(cause),
        _ => "",
    }
}

fn role_diagnostic(source: &StorageRoleFailure) -> &str {
    match source {
        StorageRoleFailure::Entry(error) => error.diagnostic(),
        StorageRoleFailure::Session(error) => error.diagnostic(),
    }
}

fn traversal_diagnostic_suffix(source: &TraversalTerminalFailure) -> String {
    let diagnostic = match source {
        TraversalTerminalFailure::Session(error) => Some(error.diagnostic()),
        TraversalTerminalFailure::ConsumerSource(error) => Some(error.diagnostic()),
        _ => None,
    };
    diagnostic.map_or_else(String::new, |diagnostic| {
        format!("; {}", safe_diagnostic_text(diagnostic))
    })
}

pub type Result<T> = std::result::Result<T, StorageError>;
pub(crate) fn operation(error: impl Into<String>) -> StorageError {
    StorageError::OperationError(error.into())
}

impl From<TarFailure> for StorageError {
    fn from(value: TarFailure) -> Self {
        Self::Archive(Box::new(value))
    }
}

impl From<RemoteScanFailure> for StorageError {
    fn from(failure: RemoteScanFailure) -> Self {
        Self::RemoteScan(Box::new(failure))
    }
}

// 原生聚合操作的已知原因保持原有边界分类，不能因一次封装改变缺失／取消语义。
impl From<EntryObservationFailure> for StorageError {
    fn from(failure: EntryObservationFailure) -> Self {
        match failure {
            EntryObservationFailure::Role(error) => Self::Role(error),
            EntryObservationFailure::Capability(error) => Self::Capability(error),
            EntryObservationFailure::ModelValue(error) => Self::ModelValue(error),
            other @ EntryObservationFailure::UnsupportedDescriptor { .. } => Self::Observation(other),
        }
    }
}

#[cfg(test)]
#[path = "storage_diagnostic_tests.rs"]
mod diagnostic_tests;
