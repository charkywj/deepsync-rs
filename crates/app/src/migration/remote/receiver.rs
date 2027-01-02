//! 远端 Receiver 按会话比较目标、接收数据并收束落盘结果。
use super::file_diff::{SignatureCalculator, calculate_block_size};
use crate::migration::file_copy::metadata as copy_metadata;
use crate::migration::file_copy::namespace as copy_namespace;
use crate::migration::file_copy::selection::unrepresentable_object;
use crate::migration::file_copy::{copied_tags_required, reuse_link};
use async_trait::async_trait;
use data_mover::storage::read_current_range;
use futures::StreamExt;
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::path::{Component, Path};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use std::time::Instant;
use task_model::TransferMode;
use task_model::observation::ObservedItem;
use task_model::{ObservedEntryExt, StorageEntryMessage};
use tokio::time::{Instant as Deadline, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::error::storage::Result as StorageResult;
use crate::scan::source::WalkDirAsyncIterator;
use crate::storage_factory::StorageContext;
use crate::task_stream::{combine_copy_failures, combine_copy_results};
use data_mover::model::{FailureClass, ObservedEntry};
#[cfg(feature = "remote")]
use data_mover::redact_storage_url;
use tokio::sync::mpsc::{self, Receiver, Sender};
#[cfg(feature = "remote")]
use tokio::time::interval;
use tracing::{debug, info, warn};
use transport::chunk::DataChunk;
use transport::directory::{DirPageResult, NdxEntry};
use transport::error::{Result as TransportResult, TransportError};
use transport::flow_control::{ReceiverCreditState, payload_credit_cost};
use transport::message::{FeatureFlags, ProgressSnapshot, ReceiverMsg, SenderMsg, SessionConfig, TransferDecision};
#[cfg(feature = "remote")]
use transport::message::{HandshakeResult, ProtocolHandshake};
use transport::traits::ReceiverTransport;

use super::disk_commit::{DcAck, DiskCommitMsg, FileOutcome, disk_commit_task};
use super::inventory::{NdxTable, protocol};
use crate::error::{AppError, Result, StorageError};
use crate::migration::settings::parse_size;

mod cleanup;
use cleanup::MirrorPlan;
mod dest_index;
mod ledger;
mod payload;
pub(crate) use dest_index::DestIndex;
use ledger::TransferLedger;
use payload::Route;

/// 所有回发共用同一写入预算，包括由流控层触发的信用返还。
struct SessionReceiver<'a> {
    inner: &'a dyn ReceiverTransport,
    budget: Duration,
    payload_progress: Arc<std::sync::Mutex<Option<Deadline>>>,
}

#[cfg(feature = "remote")]
impl SessionReceiver<'_> {
    // 整个阶段共用一次预算，跳过无关帧不能刷新时限。
    async fn setup<T>(&self, phase: &'static str, operation: impl Future<Output = Result<T>>) -> Result<T> {
        match timeout(self.budget, operation).await {
            Ok(result) => result,
            Err(_) => {
                let _ = self.close().await;
                Err(AppError::RemoteSessionIdle { phase })
            }
        }
    }
}

#[async_trait]
impl ReceiverTransport for SessionReceiver<'_> {
    async fn closed(&self) {
        self.inner.closed().await;
    }

    async fn recv(&self) -> Option<SenderMsg> {
        self.inner.recv().await
    }

    async fn send(&self, message: ReceiverMsg) -> TransportResult<()> {
        // 发送端内联传输文件时不会读后续请求。只用实际处理的在途负载续期，
        // 保持同一次写入，避免重发已经写到一半的帧。
        let mut deadline = Deadline::now() + self.budget;
        let mut write = std::pin::pin!(self.inner.send(message));
        loop {
            if let Ok(result) = timeout_at(deadline, &mut write).await {
                return result;
            }
            let last = *self
                .payload_progress
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(next) = last
                .map(|time| time + self.budget)
                .filter(|next| *next > Deadline::now())
            {
                deadline = next;
                continue;
            }
            let _ = self.close().await;
            return Err(TransportError::SendTimeout(self.budget));
        }
    }

    async fn close(&self) -> TransportResult<()> {
        self.inner.close().await
    }
}

/// 对端断开时中止纯读取，等待已提交的写入，并优先保留未确认的写入错误。
async fn run_metadata_operation(
    transport: &dyn ReceiverTransport, cancel: &CancellationToken, operation: impl Future<Output = StorageResult<()>>,
) -> Result<StorageResult<()>> {
    // 已关闭时不启动新的写入。已轮询的操作仍须等待真实结果。
    let operation = async {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        operation.await
    };
    tokio::pin!(operation);
    tokio::select! {
        biased;
        () = transport.closed() => {
            cancel.cancel();
            if let Err(error) = operation.await && !error.is_cancelled() {
                return Err(error.into());
            }
            Err(TransportError::ChannelClosed.into())
        }
        result = &mut operation => Ok(result),
    }
}

// ============================================================
// Receiver 进度跟踪（原子计数器，支持多 Receiver 聚合）
// ============================================================

/// Receiver 侧进度计数器
pub(crate) struct ReceiverProgress {
    pub(crate) files_transferred: AtomicU64,
    pub(crate) dirs_created: AtomicU64,
    pub(crate) bytes_transferred: AtomicU64,
    pub(crate) files_skipped: AtomicU64,
    pub(crate) metadata_only: AtomicU64,
    pub(crate) error_count: AtomicU64,
}

impl Default for ReceiverProgress {
    fn default() -> Self {
        Self::new()
    }
}

impl ReceiverProgress {
    pub(crate) fn new() -> Self {
        Self {
            files_transferred: AtomicU64::new(0),
            dirs_created: AtomicU64::new(0),
            bytes_transferred: AtomicU64::new(0),
            files_skipped: AtomicU64::new(0),
            metadata_only: AtomicU64::new(0),
            error_count: AtomicU64::new(0),
        }
    }

    /// 生成进度快照
    fn snapshot(&self, start_time: Instant) -> ProgressSnapshot {
        let elapsed = start_time.elapsed().as_secs_f64();
        let bytes = self.bytes_transferred.load(Ordering::Relaxed);
        ProgressSnapshot {
            receiver_id: "default".to_string(),
            files_transferred: self.files_transferred.load(Ordering::Relaxed),
            dirs_created: self.dirs_created.load(Ordering::Relaxed),
            bytes_transferred: bytes,
            files_skipped: self.files_skipped.load(Ordering::Relaxed),
            metadata_only: self.metadata_only.load(Ordering::Relaxed),
            error_count: self.error_count.load(Ordering::Relaxed),
            elapsed_secs: elapsed,
            speed_bytes_per_sec: if elapsed > 0.0 { bytes as f64 / elapsed } else { 0.0 },
        }
    }
}

/// 双进程模式的 Receiver task（入口）
///
/// 协议阶段：
/// 0. 接收 `Handshake` → 校验协议版本/能力 → 回 ack/reject（不兼容则中止）
/// 0.5 接收 `Auth` → 校验 token → 回 `AuthResult`（鉴权失败则中止，不进入 `SessionConfig`）
/// 1. 接收 `SessionConfig`
/// 2. 接收文件列表（`FilePage` → `DestIndex` 逐页比较 → 发 `TransferRequest`）与接收数据流
///    （写入目标端 → 发 `EntrySuccess`/`EntryError`）**合并为一个消费者循环并发处理**
///    （`RemoteReceiverSession::run`），两个流可以同时交付数据。
///
/// `expected_token`：`serve --token` 配置的期望值；为 `None` 时跳过鉴权（向后兼容，
/// 未配置 token 时不校验，仍需完成 `Auth` 消息交换以保持协议阶段一致）。
#[cfg(feature = "remote")]
pub(crate) async fn receive(
    transport: &dyn ReceiverTransport, dest_storage: Arc<StorageContext>, expected_token: Option<&str>,
    operation_timeout: Duration, exclusive_target: bool,
) -> Result<()> {
    info!("[Receiver Remote] Started, waiting for Handshake");

    // ── 阶段 -1: 协议握手（版本 + 能力协商），不兼容则回 reject 后立即中止 ──
    let control = SessionReceiver {
        inner: transport,
        budget: operation_timeout,
        payload_progress: Default::default(),
    };
    let negotiated_features = control
        .setup("Handshake", recv_and_negotiate_handshake(&control, &dest_storage))
        .await?;

    // ── 阶段 -0.5: Token 鉴权，失败则回 AuthResult{ok:false} 并断连、中止 ──
    control
        .setup("Auth", recv_and_check_auth(&control, expected_token))
        .await?;

    // ── 阶段 0: 接收 SessionConfig ──
    let session_config = control.setup("SessionConfig", recv_session_config(transport)).await?;
    info!(
        "[Receiver Remote] SessionConfig: src_path={}, integrity={}, acl={}",
        redact_storage_url(&session_config.src_path),
        session_config.enable_integrity_check,
        session_config.enable_acl
    );
    let delta_size_threshold =
        if session_config.transfer_mode == TransferMode::Direct && session_config.delta_size_threshold.is_none() {
            u64::MAX
        } else {
            resolve_delta_size_threshold(&session_config.delta_size_threshold)?
        };

    // ── 进度跟踪 ──
    let progress = Arc::new(ReceiverProgress::new());
    let start_time = Instant::now();
    let (progress_tx, progress_rx) = mpsc::channel::<ProgressSnapshot>(4);
    let progress_reporter = {
        let progress = progress.clone();
        let tx = progress_tx;
        tokio::spawn(async move {
            let mut interval = interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                let snapshot = progress.snapshot(start_time);
                if tx.send(snapshot).await.is_err() {
                    break;
                }
            }
        })
    };

    // ── 阶段 1+2: 文件列表与数据流合并处理，无阶段 barrier（见函数入口文档） ──
    let mut session = RemoteReceiverSession::new(
        operation_timeout,
        dest_storage,
        session_config,
        negotiated_features,
        delta_size_threshold,
        progress.clone(),
    );
    session.exclusive_target = exclusive_target;
    let run_result = session.run(transport, progress_rx).await;

    // 停止进度 reporter，发最终快照 + AllDone
    progress_reporter.abort();
    run_result?;
    session.finish(&control, start_time).await?;
    info!("[Receiver Remote] Completed");
    Ok(())
}

/// 阶段 -1：等待 Sender 的 `Handshake`，校验协议版本与能力，回发 ack/reject
///
/// 版本不兼容时发送 `Rejected` 后立即返回错误，不进入 `SessionConfig` / 文件列表阶段，
/// 确保拒绝发生在任何 `FilePage` / `TransferRequest` / `CopyEntry` 之前。
#[cfg(feature = "remote")]
async fn recv_and_negotiate_handshake(
    transport: &dyn ReceiverTransport, destination: &StorageContext,
) -> Result<FeatureFlags> {
    loop {
        match transport.recv().await {
            Some(SenderMsg::Handshake(remote)) => {
                let result = ProtocolHandshake::current().negotiate(&remote);
                let mut ack = result.clone();
                if let HandshakeResult::Accepted { copy_tags, .. } = &mut ack {
                    *copy_tags = copied_tags_required(destination)?;
                }
                match result {
                    HandshakeResult::Accepted { features, .. } => {
                        info!(
                            "[Receiver Remote] Handshake accepted, negotiated features: {:?}",
                            features
                        );
                        transport.send(ReceiverMsg::HandshakeAck(ack)).await?;
                        return Ok(features);
                    }
                    HandshakeResult::Rejected { reason } => {
                        warn!("[Receiver Remote] Handshake rejected: {}", reason);
                        transport.send(ReceiverMsg::HandshakeAck(ack)).await?;
                        return Err(TransportError::IncompatibleProtocol { reason }.into());
                    }
                }
            }
            Some(_) => warn!("[Receiver Remote] Expected Handshake, skipping"),
            None => return Err(AppError::CopyError("Transport closed before Handshake".into())),
        }
    }
}

/// 阶段 -0.5：等待 Sender 的 `Auth`，校验 token，回发 `AuthResult`
///
/// `expected_token` 为 `None` 时（Receiver 未配置 `--token`）接受任意 token，仅记录日志；
/// 配置了 token 时必须与 Sender 提供的值完全一致，否则回复失败并 `close()` 连接，
/// 确保鉴权失败发生在 `SessionConfig` / 文件列表 / 数据阶段之前。
#[cfg(feature = "remote")]
async fn recv_and_check_auth(transport: &dyn ReceiverTransport, expected_token: Option<&str>) -> Result<()> {
    loop {
        match transport.recv().await {
            Some(SenderMsg::Auth { token }) => {
                let ok = match expected_token {
                    Some(expected) => token == expected,
                    None => true,
                };
                if ok {
                    info!("[Receiver Remote] Auth accepted");
                    transport
                        .send(ReceiverMsg::AuthResult { ok: true, reason: None })
                        .await?;
                    return Ok(());
                }
                let reason = "invalid token".to_string();
                warn!("[Receiver Remote] Auth rejected: {}", reason);
                transport
                    .send(ReceiverMsg::AuthResult {
                        ok: false,
                        reason: Some(reason.clone()),
                    })
                    .await?;
                transport.close().await?;
                return Err(TransportError::AuthFailed { reason }.into());
            }
            Some(_) => warn!("[Receiver Remote] Expected Auth, skipping"),
            None => return Err(AppError::CopyError("Transport closed before Auth".into())),
        }
    }
}

/// 阶段 0：配置必须先于清单到达
#[cfg(feature = "remote")]
async fn recv_session_config(transport: &dyn ReceiverTransport) -> Result<SessionConfig> {
    match transport.recv().await {
        Some(SenderMsg::SessionConfig(config)) => Ok(config),
        Some(_) => Err(protocol("Expected SessionConfig before inventory")),
        None => Err(AppError::CopyError("Transport closed before SessionConfig".into())),
    }
}

/// delta 传输 size 门槛默认值：512MiB（当前 delta 峰值内存 ≈3× 文件大小，最坏锁在 ~1.5GB，
/// 见 issue #54 阶段 0 spec）
const DEFAULT_DELTA_SIZE_THRESHOLD_BYTES: u64 = 512 * 1024 * 1024;

/// 解析 `SessionConfig.delta_size_threshold`：`None` 时使用默认值 512MiB，`Some` 时复用
/// `parse_size`（与 `block_size` 同款人类可读格式，如 "512MiB"）。超过该 size 的文件即使
/// 数据不匹配也降级为全量传输（见远端会话的差分分类）。
fn resolve_delta_size_threshold(threshold: &Option<String>) -> Result<u64> {
    match threshold {
        Some(s) => Ok(parse_size(s)? as u64),
        None => Ok(DEFAULT_DELTA_SIZE_THRESHOLD_BYTES),
    }
}

/// 校验 Sender 提供的相对路径是否安全：拒绝绝对路径与含 `..` 组件的路径
///
/// 双进程远端模式下 Sender 不可信，若 `entry.get_relative_path()` 被恶意构造为绝对路径
/// 或含 `..` 的路径，会导致目标端在 `dest_path` 之外写入/覆盖文件（路径穿越）。
/// 此校验必须在所有以该路径驱动 `dest_storage` 写操作之前调用。
pub(crate) fn validate_relative_path(path: &Path) -> Result<()> {
    if path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(AppError::UnsafeRelativePath {
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

#[derive(Debug, Default, PartialEq, Eq)]
enum ActiveTransfer {
    #[default]
    Idle,
    Full {
        ndx: i32,
    },
    Delta {
        ndx: i32,
    },
}

/// 横跨目标目录累计，空目录结束也是一步。没有新观察时不发送心跳。
#[derive(Debug, Default)]
struct ListingProgress {
    steps: u64,
    pending: bool,
    next: Option<Deadline>,
}

impl ListingProgress {
    async fn flush(&mut self, transport: &dyn ReceiverTransport, budget: Duration) -> Result<()> {
        transport
            .send(ReceiverMsg::ListingProgress { steps: self.steps })
            .await?;
        self.pending = false;
        self.next = Some(Deadline::now() + (budget / 3).min(Duration::from_millis(250)));
        Ok(())
    }

    async fn advance(&mut self, transport: &dyn ReceiverTransport, budget: Duration) -> Result<()> {
        self.steps += 1;
        self.pending = true;
        if self.next.is_none_or(|next| Deadline::now() >= next) {
            self.flush(transport, budget).await?;
        }
        Ok(())
    }

    // 下一项可能迟迟不到，定时补发已观察到的进度。无新观察时不重复续期。
    async fn wait_for<T>(
        &mut self, transport: &dyn ReceiverTransport, budget: Duration, read: impl Future<Output = T>,
    ) -> Result<T> {
        let mut read = std::pin::pin!(read);
        if self.pending
            && let Some(next) = self.next
        {
            tokio::select! {
                biased;
                () = sleep_until(next) => self.flush(transport, budget).await?,
                result = &mut read => return Ok(result),
            }
        }
        Ok(read.await)
    }
}

struct ReceiverEvents {
    acknowledgements: mpsc::UnboundedReceiver<DcAck>,
    progress: Receiver<ProgressSnapshot>,
}

#[derive(Debug)]
struct FileFinalizationWait {
    ndx: i32,
    budget: Duration,
    deadline: Option<Deadline>,
}

/// 接收会话的在途传输、目录收尾和请求状态。
#[derive(Debug, Default)]
pub(crate) struct RemoteSessionState {
    ledger: TransferLedger,
    last_activity: Option<Deadline>,
    payload_progress: Arc<std::sync::Mutex<Option<Deadline>>>,
    inventory: VecDeque<SenderMsg>,
    inventory_bytes: usize,
    list_done: bool,
    mirror: MirrorPlan,
    listing: ListingProgress,
    ndx_table: NdxTable,
    created_dirs: Vec<i32>,
    finalized_dirs: u64,
    active_transfer: ActiveTransfer,
    credit: ReceiverCreditState,
    attempts: HashMap<i32, u8>,
    // Only set while an extended-budget destination has one admitted file.
    finalizing: Option<FileFinalizationWait>,
}

fn disk_worker_stopped() -> AppError {
    AppError::CopyError("Disk worker stopped before completion".into())
}

// 普通目录的发送端索引在发布清单时即释放，标记对象的索引保留到接收端分类完成。
fn directory_error(directory: &NdxEntry, reason: String) -> ReceiverMsg {
    if directory.entry.entry.directory_marker_object().is_some() {
        ReceiverMsg::Error {
            ndx: directory.ndx,
            reason,
        }
    } else {
        ReceiverMsg::EntryError {
            entry: directory.entry.entry.clone(),
            reason,
        }
    }
}

/// 权限点查只有读取，无在途文件时也须受会话预算和对端断连约束。
async fn wait_for_mode_confirmation(
    transport: &dyn ReceiverTransport, budget: Duration, read: impl Future<Output = StorageResult<bool>>,
) -> Result<StorageResult<bool>> {
    tokio::select! {
        biased;
        () = transport.closed() => Err(TransportError::ChannelClosed.into()),
        result = timeout(budget, read) => result.map_err(|_| AppError::RemoteSessionIdle { phase: "permission read" }),
    }
}

/// 只有实际读到的新字节才延长请求等待。读取失败可降级，断连和进度发送失败必须退出。
async fn read_basis(
    transport: &dyn ReceiverTransport, dest: &StorageContext, indexed: &NdxEntry, budget: Duration,
    signatures: &mut SignatureCalculator, byte_limit: u64,
) -> Result<StorageResult<bool>> {
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let idle = |_| AppError::RemoteSessionIdle { phase: "basis read" };
    let read = async {
        let source = dest.storage().read_source()?;
        let maximum = NonZeroUsize::new(dest.block_size() as usize).unwrap_or(NonZeroUsize::MIN);
        let open = read_current_range(
            source.as_ref(),
            indexed.entry.entry.path().clone(),
            None,
            maximum,
            cancel.clone(),
        );
        let step = (budget / 3).min(Duration::from_millis(250));
        // 打开基准也消耗对端的等待时间，首块到达时不能重新开始节流。
        let mut next_report = Deadline::now() + step;
        let mut input = timeout(budget, open).await.map_err(idle)??;
        let mut bytes = 0u64;
        let mut reported = 0;
        loop {
            // 计时器到期时若还没有进展，下一块到达后立即报告。报告不重置本次读取时限。
            let next = timeout(budget, input.next());
            tokio::pin!(next);
            let chunk = tokio::select! {
                biased;
                () = sleep_until(next_report), if bytes > reported => {
                    transport.send(ReceiverMsg::BasisProgress { ndx:indexed.ndx,bytes }).await?;
                    reported=bytes;
                    next_report=Deadline::now()+step;
                    next.await
                }
                result = &mut next => result,
            }
            .map_err(idle)?;
            let Some(chunk) = chunk else {
                return Ok::<_, AppError>(true);
            };
            let chunk = chunk?;
            // 目录观察之后基准仍可被替换或扩展，追加签名前复核累计字节。
            bytes = bytes.saturating_add(chunk.data.len() as u64);
            if bytes > byte_limit {
                return Ok(false);
            }
            signatures.push(&chunk.data);
        }
    };
    tokio::select! {
        biased;
        () = transport.closed() => Err(TransportError::ChannelClosed.into()),
        result = read => match result {
            Err(AppError::StorageError(error)) => Ok(Err(error)),
            other => other.map(Ok),
        },
    }
}

impl RemoteSessionState {
    pub(crate) fn unrepresentable_reply(
        &mut self, destination: &StorageContext, ndx: i32, entry: &ObservedItem,
    ) -> Option<ReceiverMsg> {
        let reason = unrepresentable_object(&entry.entry, destination)?;
        self.ledger.fail();
        // 历史段内所有版本共用一个 entry；只在首个版本报告一次跳过。
        Some(if entry.version_index.is_none_or(|index| index == 0) {
            ReceiverMsg::CopySkipped {
                ndx,
                reason: reason.into(),
            }
        } else {
            ReceiverMsg::ClassifiedObservation {
                ndx,
                decision: TransferDecision::Skip,
            }
        })
    }

    fn ingest_page(&mut self, page: &DirPageResult) -> Result<()> {
        self.ndx_table.ingest_page(page)
    }

    fn indexed_entry(&self, ndx: i32) -> Option<&ObservedItem> {
        self.ndx_table.get(ndx)
    }

    fn indexed_len(&self) -> usize {
        self.ndx_table.advertised()
    }

    fn classification_reply(
        &mut self, progress: &ReceiverProgress, indexed: &NdxEntry, decision: TransferDecision,
        result: StorageResult<()>,
    ) -> ReceiverMsg {
        let ndx = indexed.ndx;
        if let Err(error) = result {
            self.ledger.fail();
            progress.error_count.fetch_add(1, Ordering::Relaxed);
            return ReceiverMsg::Error {
                ndx,
                reason: error.to_string(),
            };
        }
        let counter = if decision == TransferDecision::MetadataOnly {
            &progress.metadata_only
        } else {
            &progress.files_skipped
        };
        counter.fetch_add(1, Ordering::Relaxed);
        // 链接复核可能在 RequestsDone 之后返回，用最终确认报告分类。
        if indexed.entry.get_is_symlink() {
            ReceiverMsg::VerifiedLink { ndx, decision }
        } else {
            ReceiverMsg::ClassifiedObservation { ndx, decision }
        }
    }

    async fn verify_link(
        &mut self, transport: &dyn ReceiverTransport, dest: &StorageContext, progress: &ReceiverProgress,
        indexed: &NdxEntry, decision: TransferDecision, observed: &ObservedEntry,
    ) -> Result<ReceiverMsg> {
        let cancel = CancellationToken::new();
        let update = decision == TransferDecision::MetadataOnly;
        let operation = reuse_link(dest, &indexed.entry.entry, Some(observed), update, &cancel);
        let result = run_metadata_operation(transport, &cancel, operation).await?;
        Ok(self.classification_reply(progress, indexed, decision, result))
    }

    /// 枚举失败时放弃待回写的目录元数据，避免将不完整任务视为完成。
    fn discard_directory_metadata(&mut self) {
        self.created_dirs.clear();
    }

    /// 在所有文件 durable outcome 完成后恢复目录 metadata。
    async fn finalize_directories(
        &mut self, transport: &dyn ReceiverTransport, dest: &StorageContext, idle_timeout: Duration,
    ) -> Result<()> {
        let mut next_report = Deadline::now();
        for ndx in self.created_dirs.iter().rev() {
            let entry = &self
                .ndx_table
                .get(*ndx)
                .ok_or_else(|| protocol("Missing directory metadata"))?
                .entry;
            let cancel = CancellationToken::new();
            let update = copy_metadata::set_entry_metadata(dest.storage(), entry, Some(cancel.clone()));
            if let Err(error) = run_metadata_operation(transport, &cancel, update).await? {
                self.ledger.fail();
                transport
                    .send(ReceiverMsg::EntryError {
                        entry: entry.clone(),
                        reason: error.to_string(),
                    })
                    .await?;
                continue;
            }
            self.finalized_dirs += 1;
            if Deadline::now() >= next_report {
                transport
                    .send(ReceiverMsg::DirectoriesFinalized {
                        count: self.finalized_dirs,
                    })
                    .await?;
                next_report = Deadline::now() + (idle_timeout / 3).min(Duration::from_secs(1));
            }
        }
        Ok(())
    }

    async fn begin_full(&mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, entry: ObservedItem) -> Result<bool> {
        self.ledger.check_payload(ndx)?;
        if self.ledger.terminated(ndx) {
            debug!("[Receiver Remote] dropping late FileBegin for terminated ndx {}", ndx);
            return Ok(false);
        }
        if self.active_transfer != ActiveTransfer::Idle {
            return Err(protocol("Interleaved FileBegin"));
        }
        self.active_transfer = ActiveTransfer::Full { ndx };
        dc_tx
            .send(DiskCommitMsg::FileBegin {
                ndx,
                entry: entry.into(),
            })
            .await
            .map_err(|_| disk_worker_stopped())?;
        Ok(true)
    }

    async fn push_full_chunk(&self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, chunk: DataChunk) -> Result<bool> {
        if !matches!(self.active_transfer, ActiveTransfer::Full { ndx: active } if active == ndx) {
            if self.ledger.terminated(ndx) {
                return Ok(false);
            }
            return Err(protocol("FileData outside active transfer"));
        }
        dc_tx
            .send(DiskCommitMsg::FileChunk { ndx, chunk })
            .await
            .map_err(|_| disk_worker_stopped())?;
        Ok(true)
    }

    /// Accepts one full-data chunk at the bounded disk-commit seam and returns
    /// credit only after that enqueue succeeds.
    async fn accept_full_chunk(
        &mut self, transport: &dyn ReceiverTransport, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, chunk: DataChunk,
    ) -> Result<bool> {
        let bytes = payload_credit_cost(&chunk.data);
        if !self.push_full_chunk(dc_tx, ndx, chunk).await? {
            return Ok(false);
        }
        self.credit.accepted(transport, bytes).await?;
        Ok(true)
    }

    /// 提交 active full transfer；返回 false 表示该 `EndOfFile` 应由 delta 路径处理。
    async fn commit_full(
        &mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, entry: &Arc<ObservedEntry>, source_hash: &Option<String>,
    ) -> Result<bool> {
        if self.ledger.terminated(ndx)
            || !matches!(self.active_transfer, ActiveTransfer::Full { ndx: active_ndx } if active_ndx == ndx)
        {
            return Ok(false);
        }
        self.active_transfer = ActiveTransfer::Idle;
        dc_tx
            .send(DiskCommitMsg::FileCommit {
                ndx,
                entry: entry.clone(),
                source_hash: source_hash.clone(),
            })
            .await
            .map_err(|_| disk_worker_stopped())?;
        self.ledger.submitted(ndx);
        Ok(true)
    }

    /// Lazily starts the delta stream for `ndx`. Repeated events for the same
    /// entry are idempotent; interleaved or full-transfer events are rejected.
    async fn ensure_delta_active(
        &mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, entry: &Arc<ObservedEntry>,
    ) -> Result<bool> {
        self.ledger.check_payload(ndx)?;
        if self.ledger.terminated(ndx) {
            debug!("[Receiver Remote] dropping late delta event for terminated ndx {}", ndx);
            return Ok(false);
        }
        match self.active_transfer {
            ActiveTransfer::Idle => {
                let block_size = calculate_block_size(entry.get_size());
                dc_tx
                    .send(DiskCommitMsg::DeltaBegin {
                        ndx,
                        entry: entry.clone(),
                        block_size,
                    })
                    .await
                    .map_err(|_| disk_worker_stopped())?;
                self.active_transfer = ActiveTransfer::Delta { ndx };
                Ok(true)
            }
            ActiveTransfer::Delta { ndx: active_ndx } if active_ndx == ndx => Ok(true),
            _ => Err(protocol("Interleaved delta transfer")),
        }
    }

    async fn push_delta_match(
        &mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, entry: &Arc<ObservedEntry>, block_index: u32,
    ) -> Result<bool> {
        if !self.ensure_delta_active(dc_tx, ndx, entry).await? {
            return Ok(false);
        }
        dc_tx
            .send(DiskCommitMsg::DeltaMatch {
                entry: entry.clone(),
                block_index,
            })
            .await
            .map_err(|_| disk_worker_stopped())?;
        Ok(true)
    }

    async fn push_delta_data(
        &mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, entry: &Arc<ObservedEntry>, data: bytes::Bytes,
    ) -> Result<bool> {
        if !self.ensure_delta_active(dc_tx, ndx, entry).await? {
            return Ok(false);
        }
        dc_tx
            .send(DiskCommitMsg::DeltaData {
                entry: entry.clone(),
                data,
            })
            .await
            .map_err(|_| disk_worker_stopped())?;
        Ok(true)
    }

    /// Accepts delta literal data through the same bounded-sink credit transition
    /// as full-file chunks. Match tokens intentionally carry no byte credit.
    async fn accept_delta_data(
        &mut self, transport: &dyn ReceiverTransport, dc_tx: &Sender<DiskCommitMsg>, ndx: i32,
        entry: &Arc<ObservedEntry>, data: bytes::Bytes,
    ) -> Result<bool> {
        let bytes = payload_credit_cost(&data);
        if !self.push_delta_data(dc_tx, ndx, entry, data).await? {
            return Ok(false);
        }
        self.credit.accepted(transport, bytes).await?;
        Ok(true)
    }

    /// Commits a delta stream, lazily beginning it when it contains zero tokens.
    async fn commit_delta(
        &mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: i32, entry: &Arc<ObservedEntry>, source_hash: &Option<String>,
    ) -> Result<bool> {
        if !self.ensure_delta_active(dc_tx, ndx, entry).await? {
            return Ok(false);
        }
        self.active_transfer = ActiveTransfer::Idle;
        dc_tx
            .send(DiskCommitMsg::DeltaCommit {
                ndx,
                entry: entry.clone(),
                source_hash: source_hash.clone(),
            })
            .await
            .map_err(|_| disk_worker_stopped())?;
        self.ledger.submitted(ndx);
        Ok(true)
    }

    // 落盘可能在 EOF 前失败。该编号的观察已释放，后续数据只消费信用，不再写入。
    // 当前流的非空数据、差分匹配和首次结束才续期。源端读失败时 EntryError 替代 EOF。
    async fn drain_failed_payload(
        &mut self, transport: &dyn ReceiverTransport, ndx: i32, message: SenderMsg,
    ) -> Result<bool> {
        let full = matches!(self.active_transfer, ActiveTransfer::Full { ndx: active } if active == ndx);
        let delta = matches!(self.active_transfer, ActiveTransfer::Delta { ndx: active } if active == ndx);
        let (data, active) = match message {
            SenderMsg::FileData { chunk, .. } => (chunk.data, full),
            SenderMsg::DeltaData { data, .. } => (data, delta),
            SenderMsg::DeltaMatch { .. } => return Ok(delta),
            SenderMsg::EndOfFile { .. } | SenderMsg::EntryError { .. } if full || delta => {
                self.active_transfer = ActiveTransfer::Idle;
                return Ok(true);
            }
            _ => return Ok(false),
        };
        self.credit.accepted(transport, payload_credit_cost(&data)).await?;
        Ok(active && !data.is_empty())
    }

    async fn abort_active_file(&mut self, dc_tx: &Sender<DiskCommitMsg>) {
        self.active_transfer = ActiveTransfer::Idle;
        let _ = dc_tx.send(DiskCommitMsg::AbortFile).await;
    }

    async fn handle_source_failure(&mut self, dc_tx: &Sender<DiskCommitMsg>, ndx: Option<i32>) -> bool {
        self.ledger.fail();
        match ndx {
            Some(ndx) => {
                let first_terminal = self.record_terminal(ndx);
                if matches!(
                    self.active_transfer,
                    ActiveTransfer::Full { ndx: active_ndx } | ActiveTransfer::Delta { ndx: active_ndx }
                        if active_ndx == ndx
                ) {
                    self.abort_active_file(dc_tx).await;
                }
                first_terminal && self.is_complete()
            }
            None => {
                self.abort_active_file(dc_tx).await;
                self.complete_unindexed()
            }
        }
    }

    /// 停止落盘任务并排空所有结果。目录属性要在清理之后恢复。
    async fn shutdown_disk_commit(
        &mut self, dc_tx: Sender<DiskCommitMsg>, dc_join: tokio::task::JoinHandle<Result<()>>,
        ack_rx: &mut tokio::sync::mpsc::UnboundedReceiver<DcAck>, transport: &dyn ReceiverTransport,
        progress: &ReceiverProgress,
    ) -> Result<()> {
        let _ = dc_tx.send(DiskCommitMsg::Shutdown).await;
        drop(dc_tx);
        dc_join
            .await
            .map_err(|error| crate::error::AppError::CopyError(format!("disk-commit task join: {error}")))??;
        while let Ok(DcAck { ndx, outcome }) = ack_rx.try_recv() {
            self.handle_file_outcome(transport, progress, ndx, outcome).await?;
        }
        Ok(())
    }

    /// Residual delayed credit is connection-local and no longer useful after
    /// the receive loop terminates; explicitly discard it on every terminal path.
    fn discard_residual_credit(&mut self) {
        self.credit.reset();
    }

    async fn handle_file_outcome(
        &mut self, transport: &dyn ReceiverTransport, progress: &ReceiverProgress, ndx: i32, outcome: FileOutcome,
    ) -> Result<bool> {
        let Some(ack) = self.outcome_ack(progress, ndx, outcome) else {
            return Ok(false);
        };
        transport.send(ack).await?;
        self.ledger.disk_finished(ndx);
        Ok(self.is_complete())
    }

    fn outcome_ack(&mut self, progress: &ReceiverProgress, ndx: i32, outcome: FileOutcome) -> Option<ReceiverMsg> {
        if self.ledger.terminated(ndx) {
            return None;
        }
        let (ack, terminal) = match outcome {
            FileOutcome::Success => (ReceiverMsg::Success { ndx }, true),
            FileOutcome::HashMismatch => self.redo_or_error(ndx, "hash mismatch"),
            FileOutcome::SizeMismatch => self.redo_or_error(ndx, "size mismatch"),
            FileOutcome::HardError(reason) => (ReceiverMsg::Error { ndx, reason }, true),
        };
        if !terminal {
            return Some(ack);
        }
        self.record_terminal(ndx);
        if matches!(ack, ReceiverMsg::Error { .. }) {
            self.ledger.fail();
            progress.error_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Some(ack)
    }

    fn redo_or_error(&mut self, ndx: i32, reason: &str) -> (ReceiverMsg, bool) {
        let count = self.attempts.entry(ndx).or_insert(0);
        *count += 1;
        if *count == 1 {
            (ReceiverMsg::Redo { ndx }, false)
        } else {
            (
                ReceiverMsg::Error {
                    ndx,
                    reason: reason.into(),
                },
                true,
            )
        }
    }

    fn record_terminal(&mut self, ndx: i32) -> bool {
        self.attempts.remove(&ndx);
        self.ndx_table.release(ndx);
        self.ledger.record_terminal(ndx)
    }

    fn complete_unindexed(&mut self) -> bool {
        self.ledger.record_unindexed_terminal();
        self.ledger.is_complete()
    }

    fn is_complete(&self) -> bool {
        self.ledger.is_complete()
    }

    fn counts(&self) -> (u64, u64) {
        self.ledger.counts()
    }
}

/// 一次已完成协议协商与鉴权的远端 Receiver 会话。
struct RemoteReceiverSession {
    exclusive_target: bool,
    operation_timeout: Duration,
    #[cfg(test)]
    publication_wait_budget_override: Option<Duration>,
    dest_storage: Arc<StorageContext>,
    session_config: SessionConfig,
    negotiated_features: FeatureFlags,
    delta_size_threshold: u64,
    progress: Arc<ReceiverProgress>,
}

// 签名每项 20 字节。限制单次请求的签名数，同时保留 Direct 的 20 GiB 稀疏更新。
fn basis_limits(size: u64, threshold: u64) -> (u32, u64) {
    const MAX_SIGNATURES: u64 = 262_144;
    let block_size = calculate_block_size(size);
    let budget = size
        .div_ceil(u64::from(block_size))
        .saturating_mul(2)
        .clamp(65_536, MAX_SIGNATURES);
    (block_size, threshold.min(u64::from(block_size) * budget))
}

impl RemoteReceiverSession {
    fn new(
        operation_timeout: Duration, dest_storage: Arc<StorageContext>, session_config: SessionConfig,
        negotiated_features: FeatureFlags, delta_size_threshold: u64, progress: Arc<ReceiverProgress>,
    ) -> Self {
        Self {
            exclusive_target: false,
            operation_timeout,
            #[cfg(test)]
            publication_wait_budget_override: None,
            dest_storage,
            session_config,
            negotiated_features,
            delta_size_threshold,
            progress,
        }
    }

    fn publication_wait_budget(&self, size: u64) -> Option<Duration> {
        #[cfg(test)]
        if let Some(budget) = self.publication_wait_budget_override {
            return Some(budget);
        }
        self.dest_storage
            .storage()
            .staged_destination()
            .ok()?
            .publication_wait_budget(size)
            .filter(|budget| *budget > self.operation_timeout)
    }

    /// 收到 `TransferDone` 后仍要等待所有请求和落盘结果。
    async fn run(&self, transport: &dyn ReceiverTransport, progress_rx: Receiver<ProgressSnapshot>) -> Result<()> {
        self.run_with_state(transport, progress_rx, &mut RemoteSessionState::default())
            .await
    }

    /// 需要对端供数时，发出请求和准备签名都不能阻塞前一个文件的接收。
    async fn request_file(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        indexed: &NdxEntry, decision: TransferDecision, basis_size: u64, events: &mut ReceiverEvents,
    ) -> Result<bool> {
        if !matches!(
            decision,
            TransferDecision::FullTransfer | TransferDecision::DeltaTransfer
        ) {
            return Ok(false);
        }
        let ndx = indexed.ndx;
        let size = indexed.entry.get_size();
        let mut request = ReceiverMsg::TransferRequest { ndx, decision };
        let delta = decision == TransferDecision::DeltaTransfer && self.negotiated_features.delta;
        let (block_size, byte_limit) = if delta {
            basis_limits(size, self.delta_size_threshold)
        } else {
            (0, 0)
        };
        if delta && size > self.delta_size_threshold {
            info!(
                "[Receiver Remote] {:?} size {} exceeds delta_size_threshold {} bytes, downgrading to full transfer",
                indexed.entry.get_relative_path(),
                size,
                self.delta_size_threshold
            );
        } else if delta && basis_size > byte_limit {
            info!(ndx, basis_size, byte_limit, "差分基准超出签名预算，降级全量传输");
        } else if delta {
            let mut signatures = SignatureCalculator::new(block_size);
            let read = read_basis(
                transport,
                &self.dest_storage,
                indexed,
                self.operation_timeout,
                &mut signatures,
                byte_limit,
            );
            match self.read_with_payload(transport, state, dc_tx, read).await? {
                Ok(false) => info!(ndx, byte_limit, "读取差分基准时超出签名预算，降级全量传输"),
                Ok(true) => {
                    request = ReceiverMsg::DeltaTransferRequest {
                        ndx,
                        block_size,
                        signatures: signatures.finish(),
                    }
                }
                Err(error) => warn!(?error, ndx, "读取差分基准失败，降级全量传输"),
            }
        }
        self.send_with_payload(transport, state, dc_tx, request).await?;
        state.ledger.record_request(ndx);
        // The worker has one file lifecycle, so do not queue a new source payload behind a
        // potentially long finalization. Continue routing input and terminal acknowledgements.
        if let Some(budget) = self.publication_wait_budget(size) {
            self.wait_for_file_finalization(transport, state, dc_tx, events, ndx, budget)
                .await?;
        }
        Ok(true)
    }

    /// 清单或路由失败时停止后续层级，已提交的写入仍须等待结果。
    async fn write_with_payload(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        operation: impl AsyncFnOnce(CancellationToken) -> StorageResult<()>,
    ) -> Result<StorageResult<()>> {
        let cancel = CancellationToken::new();
        let write = operation(cancel.clone());
        tokio::pin!(write);
        // 路由和写入可能在同一次轮询内完成。单独保存写结果，避免重复轮询。
        let mut outcome = None;
        let drive = async {
            tokio::select! {
                biased;
                () = transport.closed() => Err(TransportError::ChannelClosed.into()),
                result = &mut write => {
                    outcome = Some(result);
                    Ok(())
                }
            }
        };
        let routed = self.read_with_payload(transport, state, dc_tx, drive).await;
        let written = if let Some(result) = outcome {
            result
        } else {
            cancel.cancel();
            write.await
        };
        match (routed, written) {
            (Ok(()), result) => Ok(result),
            (Err(route), Err(write)) if !write.is_cancelled() => Err(combine_copy_failures(route, [write.into()])),
            (Err(route), _) => Err(route),
        }
    }

    async fn create_directory_with_payload(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        entry: &ObservedEntry,
    ) -> Result<StorageResult<()>> {
        self.write_with_payload(transport, state, dc_tx, async |cancel| {
            copy_namespace::create_dir_all(self.dest_storage.storage(), entry.path(), Some(&cancel)).await
        })
        .await
    }

    /// 处理子目录并登记会话结束时需要恢复属性的目录。
    async fn handle_directory_lifecycle(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, page: &DirPageResult,
        dest_index: &mut DestIndex, dc_tx: &Sender<DiskCommitMsg>,
    ) -> Result<()> {
        let dest = &self.dest_storage;
        for subdir in &page.subdirs {
            dest_index.mark_matched(&subdir.entry.entry);
            if let Some(reply) = state.unrepresentable_reply(dest, subdir.ndx, &subdir.entry) {
                self.send_with_payload(transport, state, dc_tx, reply).await?;
                continue;
            }
            if let Err(error) = validate_relative_path(subdir.entry.get_relative_path()) {
                warn!("[Receiver Remote] Rejecting unsafe subdir path: {}", error);
                state.ledger.fail();
                self.send_with_payload(transport, state, dc_tx, directory_error(subdir, error.to_string()))
                    .await?;
                continue;
            }
            if dest.storage().holds_directory_objects() {
                if subdir.entry.entry.directory_marker_object().is_some() {
                    let copy_tags = match copied_tags_required(dest) {
                        Ok(value) => value,
                        Err(error) => {
                            state.ledger.fail();
                            self.send_with_payload(transport, state, dc_tx, directory_error(subdir, error.to_string()))
                                .await?;
                            continue;
                        }
                    };
                    let decision = dest_index.check_directory_marker(&subdir.entry.entry, copy_tags);
                    if decision == TransferDecision::Skip {
                        self.send_with_payload(
                            transport,
                            state,
                            dc_tx,
                            ReceiverMsg::ClassifiedObservation {
                                ndx: subdir.ndx,
                                decision,
                            },
                        )
                        .await?;
                    } else {
                        self.send_with_payload(
                            transport,
                            state,
                            dc_tx,
                            ReceiverMsg::TransferRequest {
                                ndx: subdir.ndx,
                                decision,
                            },
                        )
                        .await?;
                        state.ledger.record_request(subdir.ndx);
                    }
                } else if self.session_config.delete_target
                    && let Some(marker) = dest_index.marker(&subdir.entry.entry)
                {
                    state.mirror.push(&marker);
                    dest_index.mark_directory_object_matched(&subdir.entry.entry);
                }
                continue;
            }
            if let Err(error) = self
                .create_directory_with_payload(transport, state, dc_tx, &subdir.entry.entry)
                .await?
            {
                warn!(
                    "[Receiver Remote] create_dir {:?}: {}",
                    subdir.entry.get_relative_path(),
                    error
                );
                state.ledger.fail();
                self.send_with_payload(transport, state, dc_tx, directory_error(subdir, error.to_string()))
                    .await?;
                continue;
            }
            if subdir.entry.entry.directory_marker_object().is_some() {
                self.send_with_payload(
                    transport,
                    state,
                    dc_tx,
                    ReceiverMsg::ClassifiedObservation {
                        ndx: subdir.ndx,
                        decision: TransferDecision::Skip,
                    },
                )
                .await?;
            }
            state.created_dirs.push(subdir.ndx);
        }

        Ok(())
    }

    async fn handle_base_classification(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        indexed: &NdxEntry, decision: TransferDecision,
    ) -> Result<Option<ReceiverMsg>> {
        let result = match decision {
            TransferDecision::MetadataOnly => {
                self.write_with_payload(transport, state, dc_tx, async |cancel| {
                    copy_metadata::set_entry_metadata(self.dest_storage.storage(), &indexed.entry.entry, Some(cancel))
                        .await
                })
                .await?
            }
            TransferDecision::Skip => Ok(()),
            _ => return Ok(None),
        };
        Ok(Some(state.classification_reply(
            &self.progress,
            indexed,
            decision,
            result,
        )))
    }

    /// 逐项决定跳过、元数据更新、全量或差分传输，再处理当前目录的剩余目标。
    async fn classify_page(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, page: &DirPageResult,
        dest_index: &mut DestIndex, keeps_history: bool, dc_tx: &Sender<DiskCommitMsg>, events: &mut ReceiverEvents,
    ) -> Result<()> {
        let dest_storage = &self.dest_storage;
        let progress = &self.progress;
        // 逐文件比较 → 发 TransferRequest/DeltaTransferRequest（New/Changed，前者
        // 附带 decision 供 Sender 侧统计正确分类）或 Classified（MetadataOnly/Skip，
        // Receiver 本地执行/判定，此前零 wire 流量，见 issue #23）
        for nf in &page.files {
            if let Some(reply) = state.unrepresentable_reply(dest_storage, nf.ndx, &nf.entry) {
                self.send_with_payload(transport, state, dc_tx, reply).await?;
                dest_index.mark_matched(&nf.entry.entry);
                continue;
            }
            if let Some(version) = nf.entry.view().version() {
                dest_index.mark_matched(&nf.entry.entry);
                if !keeps_history && (!version.is_latest() || version.is_delete_marker()) {
                    self.send_with_payload(
                        transport,
                        state,
                        dc_tx,
                        ReceiverMsg::ClassifiedObservation {
                            ndx: nf.ndx,
                            decision: TransferDecision::Skip,
                        },
                    )
                    .await?;
                    continue;
                }
                if !keeps_history && !dest_storage.storage().holds_directory_objects() && nf.entry.get_is_dir() {
                    self.create_directory_with_payload(transport, state, dc_tx, &nf.entry.entry)
                        .await??;
                    progress.dirs_created.fetch_add(1, Ordering::Relaxed);
                    self.send_with_payload(
                        transport,
                        state,
                        dc_tx,
                        ReceiverMsg::ClassifiedObservation {
                            ndx: nf.ndx,
                            decision: TransferDecision::FullTransfer,
                        },
                    )
                    .await?;
                    self.send_with_payload(transport, state, dc_tx, ReceiverMsg::Success { ndx: nf.ndx })
                        .await?;
                    continue;
                }
            }
            let mut decision = if nf.entry.view().version().is_some() {
                TransferDecision::FullTransfer
            } else {
                dest_index.check(&nf.entry.entry)
            };
            if decision == TransferDecision::Skip
                && let Some(listed) = dest_index.observed(&nf.entry.entry)
                && copy_metadata::needs_mode_confirmation(listed)
            {
                let check = wait_for_mode_confirmation(
                    transport,
                    self.operation_timeout,
                    copy_metadata::confirm_listed_mode(dest_storage.storage(), listed),
                );
                match self.read_with_payload(transport, state, dc_tx, check).await? {
                    Ok(true) => {}
                    Ok(false) => decision = TransferDecision::MetadataOnly,
                    Err(error) => {
                        let reply = state.classification_reply(progress, nf, decision, Err(error));
                        self.send_with_payload(transport, state, dc_tx, reply).await?;
                        continue;
                    }
                }
            }
            // 匹配的链接也先请求发送端复核原值。收到回包之前不能跳过或写入旧属性。
            if nf.entry.get_is_symlink() && matches!(decision, TransferDecision::Skip | TransferDecision::MetadataOnly)
            {
                let observed = dest_index
                    .observed(&nf.entry.entry)
                    .ok_or_else(|| protocol("Missing link observation"))?;
                state.ledger.request_link(nf.ndx, decision, observed)?;
                self.send_with_payload(
                    transport,
                    state,
                    dc_tx,
                    ReceiverMsg::TransferRequest { ndx: nf.ndx, decision },
                )
                .await?;
                continue;
            }
            if let Some(reply) = self
                .handle_base_classification(transport, state, dc_tx, nf, decision)
                .await?
            {
                self.send_with_payload(transport, state, dc_tx, reply).await?;
                continue;
            }
            let basis_size = dest_index.observed(&nf.entry.entry).map_or(0, |entry| entry.get_size());
            if self
                .request_file(transport, state, dc_tx, nf, decision, basis_size, events)
                .await?
            {
                continue;
            }
            debug_assert_eq!(
                decision,
                TransferDecision::Deleted,
                "all other classifications are handled"
            );
        }

        self.handle_directory_lifecycle(transport, state, page, dest_index, dc_tx)
            .await?;
        if self.session_config.delete_target {
            self.collect_mirror(transport, state, dc_tx, dest_index).await?;
        }
        // 每页按编号顺序建立目录回写计划，只保留未完成的请求和待回写目录。
        for item in page.files.iter().chain(&page.subdirs) {
            if !state.ledger.pending(item.ndx) && state.created_dirs.binary_search(&item.ndx).is_err() {
                state.ndx_table.release(item.ndx);
            }
        }
        Ok(())
    }

    async fn run_with_state(
        &self, transport: &dyn ReceiverTransport, progress_rx: Receiver<ProgressSnapshot>,
        state: &mut RemoteSessionState,
    ) -> Result<()> {
        let transport = &SessionReceiver {
            inner: transport,
            budget: self.operation_timeout,
            payload_progress: state.payload_progress.clone(),
        };
        let dest_storage = &self.dest_storage;
        let session_config = &self.session_config;
        let progress = &self.progress;
        info!("[Receiver Remote] Receiving file list and file data (pipelined, streaming mode)");
        // ndx 终态去重与完成判断由 session ledger 统一持有。
        // credit 策略由 transport::flow_control 的 ReceiverCreditState 持有。此循环只通过
        // session 的 accept_full_chunk/accept_delta_data 报告 bounded dc_tx 已接受 payload；
        // 阈值、累计量和 CreditGrant 构造不再属于应用层。
        // disk-commit task：全量/delta 文件均三段流式落盘（去整文件 BytesMut/token Vec）；ack
        // 经 unbounded channel 回流，避免路由 select 阻在 dc_tx.send 时不 drain ack → dc 阻在
        // ack_tx.send 的双向死锁。
        let keeps_history = dest_storage.storage().staged_destination()?.keeps_history().await?;
        let (dc_tx, dc_rx) = mpsc::channel::<DiskCommitMsg>(16);
        let (ack_tx, ack_rx) = mpsc::unbounded_channel::<DcAck>();
        let mut events = ReceiverEvents {
            acknowledgements: ack_rx,
            progress: progress_rx,
        };
        let disk_cancel = CancellationToken::new();
        let _cancel_on_drop = disk_cancel.clone().drop_guard();
        let dc_join = tokio::spawn(disk_commit_task(
            dest_storage.clone(),
            session_config.clone(),
            dc_rx,
            ack_tx,
            progress.clone(),
            disk_cancel.clone(),
        ));

        let mut ordinary_pages = 0u64;

        // 消息处理失败也要在退出前取消、排空并等待磁盘任务。
        let routed: Result<()> = async {
            // 本地进度快照不代表对端还在推进协议。仅在等待下一条消息时计时。
            // 进度和落盘回执发送期间都可能接收末项终态，重新等消息前统一复核账本。
            while !state.is_complete() {
                let deadline = *state.last_activity.get_or_insert_with(Deadline::now) + self.operation_timeout;
                let message = tokio::select! {
                    _ = sleep_until(deadline) => {
                        return Err(AppError::RemoteSessionIdle {
                            phase: if state.list_done { "transfer completion" } else { "inventory completion" },
                        });
                    }
                    Some(snapshot) = events.progress.recv() => {
                        self.send_with_payload(transport,state,&dc_tx,ReceiverMsg::Progress(snapshot)).await?;
                        continue;
                    }
                    // 落盘结果由会话统一决定确认、重试或失败。
                    ack = events.acknowledgements.recv() => {
                        self.send_disk_outcome(transport, state, &dc_tx, ack.ok_or_else(disk_worker_stopped)?).await?;
                        continue;
                    }
                    msg = state.next_frame(transport) => msg?,
                };
                match message {
                    // ── 文件列表：FilePage → DestIndex 比较 → 发 TransferRequest/DeltaTransferRequest ──
                    Some(SenderMsg::FilePage(page)) => {
                        if state.list_done {
                            return Err(protocol("Page after inventory terminal"));
                        }
                        if session_config.delete_target {
                            state.mirror.observe(&page)?;
                        } else {
                            ordinary_pages += 1;
                        }
                        let mut dest_index = self.read_destination_index(transport, state, &dc_tx, &page).await?;

                        self.classify_page(
                            transport,
                            state,
                            &page,
                            &mut dest_index,
                            keeps_history,
                            &dc_tx,
                            &mut events,
                        )
                        .await?;
                    }
                    Some(SenderMsg::FileListError { path, reason }) => {
                        return Err(AppError::RemoteAdvertisementPeerFailed {
                            diagnostic: format!("{path}: {reason}"),
                        });
                    }
                    Some(terminal @ (SenderMsg::FileListDone { .. } | SenderMsg::MirrorInventoryDone { .. })) => {
                        if state.list_done {
                            return Err(protocol("Duplicate inventory terminal"));
                        }
                        match terminal {
                            SenderMsg::MirrorInventoryDone { pages, entries } if session_config.delete_target => {
                                state.mirror.close(pages, entries, state.indexed_len())?;
                            }
                            SenderMsg::FileListDone { pages, entries } if !session_config.delete_target => {
                                if pages != ordinary_pages || entries != state.indexed_len() as u64 {
                                    return Err(protocol("Invalid inventory terminal counts"));
                                }
                            }
                            _ => return Err(protocol("Inventory scope differs from session intent")),
                        }
                        state.list_done = true;
                        self.send_with_payload(transport, state, &dc_tx, ReceiverMsg::RequestsDone)
                            .await?;
                    }

                    Some(terminal @ (SenderMsg::TransferDone | SenderMsg::MirrorTransferDone)) => {
                        if matches!(terminal, SenderMsg::MirrorTransferDone) != session_config.delete_target
                            || !state.list_done
                        {
                            return Err(protocol("Transfer terminal does not match inventory scope"));
                        }
                        let complete = state.ledger.observe_transfer_done()?;
                        let (completed, requested) = state.counts();
                        debug!(
                            "[Receiver Remote] TransferDone received ({}/{} data transfers completed so far)",
                            completed, requested
                        );
                        if complete {
                            info!("[Receiver Remote] All transfers complete");
                            break;
                        }
                    }
                    Some(frame) => match self.route_payload(transport, state, &dc_tx, frame).await? {
                        Route::Done => break,
                        Route::Ignored => continue,
                        Route::Progress => {}
                    },
                    None => return Err(protocol("Transport closed during file list/data phase")),
                }
                state.last_activity = Some(Deadline::now());
            }
            Ok(())
        }
        .await;
        if routed.is_err() {
            disk_cancel.cancel();
            progress.error_count.fetch_add(1, Ordering::Relaxed);
            // 已收集的候选仍未进入清理，不能仅用范围事件替代已知路径。
            if session_config.delete_target {
                state.mirror.report_incomplete(transport, self.operation_timeout).await;
            }
            let _ = transport.close().await;
            state.abort_active_file(&dc_tx).await;
            state.discard_directory_metadata();
        }
        let shutdown_result = state
            .shutdown_disk_commit(dc_tx, dc_join, &mut events.acknowledgements, transport, progress)
            .await;
        // 即使落盘任务退出失败，连接上的剩余信用也必须清零。
        state.discard_residual_credit();
        if let Err(error) = routed {
            if let Err(cleanup_error) = shutdown_result {
                warn!(%cleanup_error, "disk cleanup failed after enumeration failure");
            }
            return Err(error);
        }
        shutdown_result?;

        // 目录属性属于本轮发布，任一失败都禁止清理。先处理子目录，避免父级权限影响后代。
        state
            .finalize_directories(transport, dest_storage, self.operation_timeout)
            .await?;
        if session_config.delete_target {
            let ready = state.ledger.successful() && state.active_transfer == ActiveTransfer::Idle;
            let cleanup = state
                .mirror
                .execute(
                    transport,
                    dest_storage,
                    ready,
                    self.exclusive_target,
                    &disk_cancel,
                    self.operation_timeout,
                )
                .await;
            // 已删除子项可能改变父目录时间，后续候选失败也必须尝试恢复。
            if !state.mirror.changed_parents.is_empty() {
                state.created_dirs.retain(|ndx| {
                    state
                        .ndx_table
                        .get(*ndx)
                        .is_some_and(|dir| state.mirror.changed_parents.contains(dir.entry.get_relative_path()))
                });
                let restored = state
                    .finalize_directories(transport, dest_storage, self.operation_timeout)
                    .await;
                return combine_copy_results([cleanup, restored]);
            }
            cleanup?;
        }
        Ok(())
    }

    /// 落盘收束成功后发送最终快照和会话终态。
    async fn finish(&self, transport: &dyn ReceiverTransport, start_time: Instant) -> Result<()> {
        transport
            .send(ReceiverMsg::Progress(self.progress.snapshot(start_time)))
            .await?;
        transport.send(ReceiverMsg::AllDone).await?;
        Ok(())
    }

    /// 迭代器归会话持有，嵌套路由提前返回时仍能关闭并等待生产任务。
    async fn receive_listing(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        iterator: &WalkDirAsyncIterator, mut visit: impl FnMut(&mut MirrorPlan, Arc<ObservedEntry>) -> bool,
    ) -> Result<()> {
        // 枚举时帧路由也要借用会话状态。候选只由枚举更新，出错时同样归还。
        let mut plan = std::mem::take(&mut state.mirror);
        let mut listing = std::mem::take(&mut state.listing);
        listing
            .next
            .get_or_insert_with(|| Deadline::now() + (self.operation_timeout / 3).min(Duration::from_millis(250)));
        let enumerate = async {
            while let Some(message) = listing
                .wait_for(transport, self.operation_timeout, iterator.next())
                .await?
            {
                if let StorageEntryMessage::Scanned(entry) = message {
                    if !visit(&mut plan, entry) {
                        iterator.close();
                        break;
                    }
                    listing.advance(transport, self.operation_timeout).await?;
                }
            }
            listing
                .wait_for(transport, self.operation_timeout, iterator.wait_for_producer())
                .await?;
            listing.advance(transport, self.operation_timeout).await
        };
        let read = async {
            tokio::select! {
                biased;
                () = transport.closed() => Err(TransportError::ChannelClosed.into()),
                result = enumerate => result,
            }
        };
        let result = self.read_with_payload(transport, state, dc_tx, read).await;
        state.mirror = plan;
        state.listing = listing;
        if result.is_err() {
            iterator.close();
            iterator.wait_for_producer().await;
            if let Some(error) = iterator.take_error().filter(|error| !error.is_cancelled()) {
                return combine_copy_results([result, Err(error.into())]);
            }
        }
        result
    }

    /// 目标端枚举失败时，不能据此判定文件缺失或需要删除。
    async fn read_destination_index(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        page: &DirPageResult,
    ) -> Result<DestIndex> {
        let directory = page.dir_path.as_str();
        let storage = &self.dest_storage;
        let mut index = DestIndex::new();
        let reading = storage.read_directory(
            Path::new(directory),
            copied_tags_required(storage)?,
            self.session_config.enable_acl,
            self.operation_timeout,
        );
        let iterator = match tokio::select! {
            biased;
            () = transport.closed() => return Err(TransportError::ChannelClosed.into()),
            result = reading => result,
        } {
            Ok(iterator) => iterator,
            Err(error) if error.is_not_found() => return Ok(index),
            Err(error) => return Err(error.into()),
        };
        // 目标目录可能远大于源页。只缓存比较需要的路径及对应的独立目录标记，
        // 其余观察直接计入整轮清理预算。超限后继续比较，避免漏掉后面的匹配项。
        let needs_comparison = DestIndex::page_filter(page, storage.storage().holds_directory_objects());
        let mut observed = false;
        let mut stopped_for_limit = false;
        self.receive_listing(transport, state, dc_tx, &iterator, |plan, entry| {
            observed = true;
            if needs_comparison(&entry) {
                index.insert(entry);
            } else if self.session_config.delete_target {
                plan.push(&entry);
                if page.files.is_empty() && page.subdirs.is_empty() && plan.failed() {
                    stopped_for_limit = true;
                    return false;
                }
            }
            true
        })
        .await?;
        if let Some(error) = iterator.take_error() {
            // 空源页超限时主动关闭生产者，保留原始超限原因及逐项通知。
            if stopped_for_limit && error.is_cancelled() {
                return Ok(index);
            }
            let missing_root = matches!(&error,
                StorageError::TraversalEntry { path, source, .. }
                    if path.as_str() == directory && source.class() == FailureClass::NotFound);
            if !observed && (missing_root || error.is_not_found()) {
                return Ok(index);
            }
            return Err(error.into());
        }
        Ok(index)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::field_reassign_with_default, clippy::unwrap_used)]
mod tests;
