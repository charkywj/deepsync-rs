//! Receiver 单文件落盘生命周期：消费 full/delta 文件命令，
//! 通过任务持有的会话驱动原生 expert destination 的 prepare、write、complete 生命周期。
//! 接收完成后先校验长度及源摘要，再由引擎读回校验并发布；目录和符号链接即时完成。
//! delta token 经 Reconstructor 重建，basis 区间通过源角色读取。

use super::file_commit::stream as commit_stream;
use crate::scan::observe_path;
pub mod stream;
use data_mover::storage::{PositionedChunk, read_current_range};
use futures::StreamExt;
use std::num::NonZeroUsize;
use transport::chunk::DataChunk;
// 标准库
use std::sync::Arc;
use std::sync::atomic::Ordering;
use task_model::ObservedEntryExt;

// 外部 crate
use super::file_commit::stream::{StreamChunk, StreamHandle};
use super::file_diff::{DeltaToken, ReconstructStep, Reconstructor};
use crate::error::StorageError;
use crate::error::storage::Result as StorageResult;
use crate::migration::file_copy::metadata::ownership_error;
use crate::storage_factory::StorageContext;
use bytes::{Bytes, BytesMut};
use data_mover::model::{BackendKind, ObservedEntry};
use task_model::observation::ObservedItem;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};
use transport::message::SessionConfig;

// 内部模块
use super::disk_commit::{DcAck, FileOutcome};
use super::receiver::{ReceiverProgress, validate_relative_path};
use crate::error::{AppError, Result};

/// 当前正在流式写入的文件上下文。
struct ActiveFile {
    /// Receiver 请求索引，在完整落盘生命周期中保持权威关联。
    ndx: i32,
    /// 目标端文件 entry（最终路径及暂存元数据计划的依据）
    entry: ObservedItem,
    /// 向 `write_chunk_stream` 内部 channel 转发数据块的发送端
    tx_inner: mpsc::Sender<StreamChunk>,
    /// 后台写任务句柄，channel 关闭后收尾并返回结果
    write_join: JoinHandle<StorageResult<()>>,
    /// expert destination 的会话状态（write 任务持有其 clone）
    handle: StreamHandle,
    /// 声明的文件总大小（输入长度及摘要校验用）
    size: u64,
    /// 权威 transfer mode；delta 状态只存在于 delta variant 中。
    mode: ActiveFileMode,
}

enum ActiveFileMode {
    Full,
    Delta(DeltaCtx),
}

enum FileCommitState {
    Idle,
    FullActive(ActiveFile),
    DeltaActive(ActiveFile),
    Committing,
    Failed,
    Completed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileTransferMode {
    Full,
    Delta,
}

impl ActiveFileMode {
    fn transfer_mode(&self) -> FileTransferMode {
        match self {
            Self::Full => FileTransferMode::Full,
            Self::Delta(_) => FileTransferMode::Delta,
        }
    }
}

/// 模块内部保留 typed error；仅在 `DcAck` seam 转换为 wire outcome。
enum CommitOutcome {
    Success,
    HashMismatch,
    SizeMismatch,
    HardError(AppError),
}

/// delta 重建期间的可变状态。
struct DeltaCtx {
    reconstructor: Reconstructor,
    /// 已写入输出流的字节数：下一个 `DataChunk` 的 offset（与 basis 偏移无关，
    /// 由 token 到达顺序单调递增）
    write_pos: u64,
    pending_basis: Option<(u64, u32, u64)>,
}

/// 持有 disk-commit 接受的单个文件完整落盘生命周期。
/// 外层 task 只分派命令；本模块决定文件是否 active 以及如何 settle。
pub(crate) struct FileCommitter {
    dest: Arc<StorageContext>,
    session: SessionConfig,
    ack_tx: mpsc::UnboundedSender<DcAck>,
    progress: Arc<ReceiverProgress>,
    state: FileCommitState,
    cancel: CancellationToken,
}

impl FileCommitter {
    pub(crate) fn new(
        dest: Arc<StorageContext>, session: SessionConfig, ack_tx: mpsc::UnboundedSender<DcAck>,
        progress: Arc<ReceiverProgress>, cancel: CancellationToken,
    ) -> Self {
        Self {
            dest,
            session,
            ack_tx,
            progress,
            state: FileCommitState::Idle,
            cancel,
        }
    }

    pub(crate) async fn begin_full(&mut self, ndx: i32, entry: ObservedItem) {
        self.begin(ndx, entry, None).await;
    }

    pub(crate) async fn begin_delta(&mut self, ndx: i32, entry: Arc<ObservedEntry>, block_size: u32) {
        self.begin(ndx, entry.into(), Some(block_size)).await;
    }

    async fn begin(&mut self, ndx: i32, entry: ObservedItem, delta_block_size: Option<u32>) {
        if matches!(
            self.state,
            FileCommitState::FullActive(_) | FileCommitState::DeltaActive(_) | FileCommitState::Committing
        ) {
            warn!(
                "[dc] rejecting begin for {:?} while another file is active",
                entry.get_relative_path()
            );
            return;
        }
        if let Err(error) = validate_relative_path(entry.get_relative_path()) {
            warn!(
                "[dc] rejecting unsafe relative path {:?}: {error}",
                entry.get_relative_path()
            );
            self.state = FileCommitState::Failed;
            self.report(ndx, CommitOutcome::HardError(error));
            return;
        }

        let basis_size = if delta_block_size.is_some() {
            match observe_path(self.dest.storage(), entry.get_relative_path()).await {
                Ok(basis) => basis.get_size(),
                Err(error) if error.is_not_found() => entry.get_size(),
                Err(error) => {
                    self.state = FileCommitState::Failed;
                    self.report(ndx, stage_error("basis describe", error.into()));
                    return;
                }
            }
        } else {
            0
        };
        match commit_stream::prepare_observed_stream(
            &self.dest,
            entry.view(),
            self.session.transfer_mode,
            self.cancel.clone(),
        )
        .await
        {
            Ok(handle) => {
                let (tx_inner, rx_inner) = mpsc::channel::<StreamChunk>(8);
                let writer_handle = handle.clone();
                let write_join =
                    tokio::spawn(async move { commit_stream::write_planned_stream(rx_inner, &writer_handle).await });
                let size = entry.get_size();
                let mode = delta_block_size.map_or(ActiveFileMode::Full, |block_size| {
                    ActiveFileMode::Delta(DeltaCtx {
                        reconstructor: Reconstructor::new(block_size, basis_size),
                        write_pos: 0,
                        pending_basis: None,
                    })
                });
                let active = ActiveFile {
                    ndx,
                    entry,
                    tx_inner,
                    write_join,
                    handle,
                    size,
                    mode,
                };
                self.state = match active.mode {
                    ActiveFileMode::Full => FileCommitState::FullActive(active),
                    ActiveFileMode::Delta(_) => FileCommitState::DeltaActive(active),
                };
            }
            Err(error) => {
                error!("[dc] prepare_stream {:?}: {error}", entry.get_relative_path());
                self.state = FileCommitState::Failed;
                self.report(ndx, CommitOutcome::HardError(AppError::from(error)));
            }
        }
    }

    pub(crate) async fn push_full(&self, ndx: i32, chunk: DataChunk) {
        let FileCommitState::FullActive(active) = &self.state else {
            debug!("[dc] full chunk without active stream: ndx={ndx}");
            return;
        };
        if active.ndx != ndx {
            debug!("[dc] rejecting full chunk for non-matching active stream");
            return;
        }
        let DataChunk { offset, data } = chunk;
        let positioned = PositionedChunk { offset, data };
        if active.tx_inner.send(StreamChunk::from(positioned)).await.is_err() {
            debug!(
                "[dc] write channel closed early for {:?}",
                active.entry.get_relative_path()
            );
        }
    }

    pub(crate) async fn push_delta(&mut self, entry: &ObservedEntry, token: DeltaToken) {
        let FileCommitState::DeltaActive(active) = &mut self.state else {
            debug!(
                "[dc] delta token for {:?} without active stream",
                entry.get_relative_path()
            );
            return;
        };
        if active.entry.get_relative_path() != entry.get_relative_path() {
            debug!("[dc] rejecting delta token for non-matching active stream");
            return;
        }
        let ndx = active.ndx;
        let ActiveFileMode::Delta(delta) = &mut active.mode else {
            debug!(
                "[dc] delta token for {:?} on non-delta active stream",
                entry.get_relative_path()
            );
            return;
        };

        let step = delta.reconstructor.push(&token);
        if let ReconstructStep::NeedBasis { offset, len } = step {
            if let Some((start, pending_len, _)) = &mut delta.pending_basis
                && *start + u64::from(*pending_len) == offset
                && u64::from(*pending_len) + u64::from(len) <= 2 * 1024 * 1024
            {
                *pending_len += len;
                delta.write_pos += u64::from(len);
                return;
            }
        }
        if let Err(error) = flush_basis(&self.dest, active).await {
            let previous = std::mem::replace(&mut self.state, FileCommitState::Failed);
            if let FileCommitState::DeltaActive(active) = previous {
                settle_and_remove(&self.dest, active).await;
            }
            self.report(ndx, stage_error("basis read", error));
            return;
        }
        let ActiveFileMode::Delta(delta) = &mut active.mode else {
            return;
        };
        match step {
            ReconstructStep::NeedBasis { offset, len } => {
                delta.pending_basis = Some((offset, len, delta.write_pos));
                delta.write_pos += u64::from(len);
            }
            ReconstructStep::Ready(data) => {
                let offset = delta.write_pos;
                delta.write_pos += data.len() as u64;
                let _ = active
                    .tx_inner
                    .send(StreamChunk::from(PositionedChunk { offset, data }))
                    .await;
            }
        }
    }

    pub(crate) async fn commit(
        &mut self, ndx: i32, entry: &ObservedEntry, source_hash: Option<String>, expected_mode: FileTransferMode,
    ) {
        let active = match &self.state {
            FileCommitState::FullActive(active) | FileCommitState::DeltaActive(active) => active,
            _ => {
                warn!("[dc] commit without active stream: {:?}", entry.get_relative_path());
                return;
            }
        };
        let mode_matches = active.mode.transfer_mode() == expected_mode;
        if active.ndx != ndx || active.entry.get_relative_path() != entry.get_relative_path() || !mode_matches {
            warn!(
                "[dc] rejecting commit for non-matching active stream: {:?}",
                entry.get_relative_path()
            );
            return;
        }
        if let FileCommitState::DeltaActive(active) = &mut self.state
            && let Err(error) = flush_basis(&self.dest, active).await
        {
            let previous = std::mem::replace(&mut self.state, FileCommitState::Failed);
            if let FileCommitState::DeltaActive(active) = previous {
                settle_and_remove(&self.dest, active).await;
            }
            self.report(ndx, stage_error("basis read", error));
            return;
        }
        let previous = std::mem::replace(&mut self.state, FileCommitState::Committing);
        let active = match previous {
            FileCommitState::FullActive(active) | FileCommitState::DeltaActive(active) => active,
            _ => unreachable!("validated active state changed before commit"),
        };
        let outcome = finalize_file(
            &self.session,
            active,
            source_hash,
            &self.progress,
            self.dest.storage().kind(),
        )
        .await;
        self.state = match &outcome {
            CommitOutcome::Success => FileCommitState::Completed,
            _ => FileCommitState::Failed,
        };
        self.report(ndx, outcome);
    }

    pub(crate) async fn abort(&mut self) {
        match std::mem::replace(&mut self.state, FileCommitState::Idle) {
            FileCommitState::FullActive(active) | FileCommitState::DeltaActive(active) => {
                settle_and_remove(&self.dest, active).await;
            }
            _ => {}
        }
    }

    pub(crate) async fn shutdown(&mut self) {
        self.abort().await;
    }

    fn report(&self, ndx: i32, outcome: CommitOutcome) {
        let outcome = match outcome {
            CommitOutcome::Success => FileOutcome::Success,
            CommitOutcome::HashMismatch => FileOutcome::HashMismatch,
            CommitOutcome::SizeMismatch => FileOutcome::SizeMismatch,
            CommitOutcome::HardError(error) => FileOutcome::HardError(error.to_string()),
        };
        let _ = self.ack_tx.send(DcAck { ndx, outcome });
    }
}

/// 关闭输入后校验长度和源摘要，再由 expert 引擎校验目标并发布。
/// 失败由会话清理其拥有的 stage，上报 outcome 后由 Receiver 决定是否 redo。
async fn finalize_file(
    session: &SessionConfig, a: ActiveFile, source_hash: Option<String>, progress: &Arc<ReceiverProgress>,
    target: BackendKind,
) -> CommitOutcome {
    let ActiveFile {
        entry,
        tx_inner,
        write_join,
        handle,
        size,
        ..
    } = a;
    // 关闭 channel → write_chunk_stream 收尾
    drop(tx_inner);

    // 等写任务结束：JoinError 与 StorageError 都经 #[from] 收敛为 AppError
    let write_result: Result<()> = match write_join.await {
        Ok(inner) => inner.map_err(AppError::from),
        Err(join_err) => Err(AppError::from(join_err)),
    };
    if let Err(e) = write_result {
        error!("[dc] write {:?}: {}", entry.get_relative_path(), e);
        let _ = handle.discard().await;
        let received = handle.received_size().await;
        if received > size || (handle.input_ended().await && received < size) {
            return CommitOutcome::SizeMismatch;
        }
        return CommitOutcome::HardError(e);
    }

    // 数据长度及源端摘要先校验；目标端读回校验由 expert complete 负责。
    if handle.received_size().await != size {
        let _ = handle.discard().await;
        return CommitOutcome::SizeMismatch;
    }
    if session.enable_integrity_check
        && let Some(expected) = source_hash.as_ref()
        && &handle.received_hash().await != expected
    {
        let _ = handle.discard().await;
        return CommitOutcome::HashMismatch;
    }

    let with_ownership_context = |error| ownership_error(error, target, entry.view().payload());
    let published = match commit_stream::publish_chunk_stream(handle)
        .await
        .map_err(with_ownership_context)
    {
        Ok(published) => published,
        Err(error) => {
            error!("[dc] commit {:?}: {}", entry.get_relative_path(), error);
            return CommitOutcome::HardError(error.into());
        }
    };
    progress
        .bytes_transferred
        .fetch_add(published.written_bytes, Ordering::Relaxed);
    if let Err(error) = published.metadata.map_err(with_ownership_context) {
        error!(
            "[dc] verify published metadata {:?}: {}",
            entry.get_relative_path(),
            error
        );
        return stage_error("数据已发布，但元数据未就绪，禁止删源", error.into());
    }

    if entry.get_is_dir() {
        progress.dirs_created.fetch_add(1, Ordering::Relaxed);
    } else {
        progress.files_transferred.fetch_add(1, Ordering::Relaxed);
    }
    CommitOutcome::Success
}

/// 消费一个 delta token（`Match`/`Data`）：推进 `Reconstructor` 状态机，按需读 basis
/// block，生成 `DataChunk` 转发给 `write_chunk_stream` 的 channel。
///
/// `entry` 取自消息本身（而非 `active` 内部，因为 `active` 可能为 `None`/非 delta 时
/// 仍需用于日志），实际 basis 读用 `active.entry`（`DeltaBegin` 时已固定，权威来源）。
/// basis 读失败视为该文件的 `HardError`，中止当前 `ActiveFile`（清理当前 stage，语义同
/// `AbortFile`）——中止后残余 token 因 `active` 已为 `None` 被静默丢弃，与 `FileChunk`
/// 的"写 channel 已关闭"降噪处理同构。
async fn settle_and_remove(_dest: &StorageContext, active: ActiveFile) {
    let ActiveFile {
        tx_inner,
        write_join,
        handle,
        ..
    } = active;
    handle.cancel();
    drop(tx_inner);
    let _ = write_join.await;
    let _ = handle.discard().await;
}

fn stage_error(stage: &'static str, source: AppError) -> CommitOutcome {
    CommitOutcome::HardError(AppError::FileCommitStage {
        stage,
        source: Box::new(source),
    })
}

/// 为 delta 重建读取当前 basis 的精确区间；原生流校验身份、版本和完整范围。
/// 单块结果直接移动，多块结果才分配重建器要求的连续缓冲区。
async fn read_basis_block(
    dest: &Arc<StorageContext>, entry: &Arc<ObservedEntry>, offset: u64, len: u32,
) -> Result<Bytes> {
    let source = dest.storage().read_source().map_err(StorageError::from)?;
    let maximum = NonZeroUsize::new(dest.block_size() as usize).unwrap_or(NonZeroUsize::MIN);
    let input = read_current_range(
        source.as_ref(),
        entry.path().clone(),
        Some(offset..offset + u64::from(len)),
        maximum,
        CancellationToken::new(),
    )
    .await
    .map_err(StorageError::from)?;
    let mut input = input.map(|item| item.map_err(StorageError::from));
    let Some(first) = input.next().await.transpose()? else {
        return Ok(Bytes::new());
    };
    let Some(second) = input.next().await.transpose()? else {
        return Ok(first.data);
    };
    let mut buffer = BytesMut::with_capacity(len as usize);
    buffer.extend_from_slice(&first.data);
    buffer.extend_from_slice(&second.data);
    while let Some(chunk) = input.next().await.transpose()? {
        buffer.extend_from_slice(&chunk.data);
    }
    Ok(buffer.freeze())
}

/// 连续的 basis 引用合并为有界读取，避免大文件逐块反复打开和描述目标。
async fn flush_basis(dest: &Arc<StorageContext>, active: &mut ActiveFile) -> Result<()> {
    let ActiveFileMode::Delta(delta) = &mut active.mode else {
        return Ok(());
    };
    let Some((offset, len, write_offset)) = delta.pending_basis.take() else {
        return Ok(());
    };
    let data = read_basis_block(dest, &active.entry.entry, offset, len).await?;
    active
        .tx_inner
        .send(StreamChunk {
            chunk: PositionedChunk {
                offset: write_offset,
                data,
            },
            unchanged_basis: offset == write_offset,
        })
        .await
        .map_err(|_| AppError::CopyError("Delta destination writer closed".into()))?;
    Ok(())
}
