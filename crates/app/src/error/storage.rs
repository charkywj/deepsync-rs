use std::{error::Error, iter};

use data_mover::error::StorageError as NativeStorageError;
use data_mover::integrity::IntegritySide as NativeIntegritySide;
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
        BackendConnectError, CapabilityUnavailable, CreateDirectoryAllFailure, DeleteTreeTerminalFailure,
        NamespaceReadFailure, PurgeFailure, StorageRoleFailure,
    },
    tar_pack::TarFailure,
    transfer::{DirectPatchError, TransferFailure, TransferOutcome, TransferValueError},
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
    #[error("Data mismatch: {0:?}")]
    MismatchData(Vec<MismatchDataField>),
    #[error("Metadata mismatch: {0:?}")]
    MismatchMeta(Vec<MismatchMetaField>),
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
impl StorageError {
    pub(crate) fn published_data(&self) -> Option<&TransferOutcome> {
        match self {
            Self::PublishedDataMetadata { data, .. } => Some(data),
            Self::Transfer(error) => error.published_data(),
            Self::TransferAndMetadata { data, .. } => data.published_data(),
            _ => None,
        }
    }
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::FileNotFound(_) | Self::DirectoryNotFound(_))
            || matches!(self, Self::Role(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::NotFound)
    }
    pub fn is_cancelled(&self) -> bool {
        match self {
            Self::Cancelled | Self::MetadataVerification(MetadataVerificationError::Cancelled) => true,
            Self::MetadataApplication(error) => metadata_cancelled(error),
            Self::NamespaceRead(NamespaceReadFailure::Cancelled { .. }) => true,
            Self::Role(source) | Self::SourceCleanupContentUnverified { source, .. } => role_cancelled(source),
            Self::TargetPersistenceUnconfirmed { source, .. } => role_cancelled(source),
            Self::SourcePurgeRefused { source, .. } => iter::once(source.source.as_ref())
                .chain(source.additional.iter().map(|(_, cause)| cause))
                .all(role_cancelled),
            Self::PublishedDataMetadata { source, .. } | Self::HistoryCleanupVerification { source, .. } => {
                source.is_cancelled()
            }
            Self::TransferAndMetadata { data, metadata } => data.is_cancelled() && metadata.is_cancelled(),
            Self::Transfer(failure) => {
                // 丢失发布确认或有独立清理／属性失败时保留真实错误。
                !failure.has_pending_cleanup()
                    && failure.cleanup_failure().is_none()
                    && failure.metadata_refusal().is_none()
                    && match failure
                        .source()
                        .and_then(|source| source.downcast_ref::<StorageRoleFailure>())
                    {
                        Some(source) => {
                            role_cancelled(source) && failure.metadata_failure().is_none_or(metadata_cancelled)
                        }
                        None => failure.metadata_failure().is_some_and(metadata_cancelled),
                    }
            }
            Self::DirectPatch(error) => error.is_cancelled(),
            _ => false,
        }
    }
}

fn metadata_cancelled(error: &MetadataApplicationFailure) -> bool {
    error.failures().iter().all(|failure| {
        failure.kind() == ApplicationFailureKind::Cancelled && failure.storage_error().is_none_or(role_cancelled)
    })
}

fn role_cancelled(error: &StorageRoleFailure) -> bool {
    let (class, transience) = match error {
        StorageRoleFailure::Entry(error) => (error.class(), error.transience()),
        StorageRoleFailure::Session(error) => (error.class(), error.transience()),
    };
    class == FailureClass::Cancelled && transience != Transience::Unknown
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
