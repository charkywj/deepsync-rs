use crate::migration::file_copy::selection::content_history;
#[cfg(target_os = "linux")]
use crate::migration::remote::test_file_acl;
use crate::observed_fixtures::observation;
use crate::scan::observe_path;
#[cfg(target_os = "linux")]
use crate::scan::observe_path_with_plan;
use data_mover::filter::parse_filter_expression;
use data_mover::model::{
    BackendIdentity, BackendKind, EntryKind, EntryOperationFailure, HistoryOrder, IdentityStrength,
    MAX_HISTORY_RECORDS, ObjectHistory, Operation, OwnershipMode, RecordKind, SourceIdentity, Transience,
    VersionRecord,
};
#[cfg(target_os = "linux")]
use data_mover::model::{ObservationMode, ObservationPlan};
#[cfg(target_os = "linux")]
use data_mover::model::{StorageTimestamp, TimePrecision};
#[cfg(target_os = "linux")]
use data_mover::storage::MetadataMutation;
use data_mover::{
    model::{AclMetadata, MetadataObservation, MetadataObservationParts, MetadataProvenance, StoragePath},
    storage::{
        CreateSymlinkRequest, ListRequest, ListingStream, Namespace, PurgeFailure, PurgeOutcome, SourceDescriptor,
        StorageBuilder, StorageRoleFailure,
    },
};
use std::fs;
use std::fs::{File, Permissions};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::UNIX_EPOCH;
use tokio::runtime::Builder;
use tokio::sync::{Notify, oneshot};
use tokio::task;
use tokio::time::{advance, pause, resume, sleep, timeout};

use super::super::inventory::NdxEvent;
use async_trait::async_trait;
use bytes::Bytes;
use transport::directory::{DirPageResult, NdxEntry};

use super::super::inventory::directory_pages;
use crate::scan::source::WalkOptions;
use crate::storage_factory::{StorageRole, create_storage_for_role};
use tempfile::tempdir;
use tokio::sync::{Mutex as TokioMutex, mpsc};
use transport::error::Result as TransportResult;
use transport::in_process::{create_in_process_pair, create_in_process_pair_with_capacity};
use transport::traits::{ReceiverTransport, SenderTransport};

use super::*;

async fn create_storage(path: &str, block_size: Option<u64>, ensure_dir: bool) -> Result<StorageContext> {
    let role = if ensure_dir {
        StorageRole::Destination
    } else {
        StorageRole::Source
    };
    create_storage_for_role(path, block_size, ensure_dir, role).await
}

struct RecordingReceiverTransport {
    incoming: TokioMutex<mpsc::Receiver<SenderMsg>>,
    sent: TokioMutex<Vec<ReceiverMsg>>,
    fail_credit: bool,
    closed: AtomicBool,
}

#[async_trait]
impl ReceiverTransport for RecordingReceiverTransport {
    async fn closed(&self) {
        std::future::pending::<()>().await;
    }

    async fn recv(&self) -> Option<SenderMsg> {
        self.incoming.lock().await.recv().await
    }

    async fn send(&self, message: ReceiverMsg) -> TransportResult<()> {
        if self.fail_credit && matches!(message, ReceiverMsg::CreditGrant { .. }) {
            return Err(transport::error::TransportError::ChannelClosed);
        }
        self.sent.lock().await.push(message);
        Ok(())
    }

    async fn close(&self) -> TransportResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

pub(super) fn session_config() -> SessionConfig {
    SessionConfig {
        transfer_mode: TransferMode::Direct,
        src_path: String::new(),
        qos: None,
        peak_qos_rate: 1.0,
        iops: None,
        enable_integrity_check: false,
        enable_acl: false,
        is_source_reserved: true,
        block_size: None,
        delete_target: false,
        delta_size_threshold: None,
    }
}

fn progress_snapshot() -> ProgressSnapshot {
    ProgressSnapshot {
        receiver_id: "characterization".into(),
        files_transferred: 0,
        dirs_created: 0,
        bytes_transferred: 0,
        files_skipped: 0,
        metadata_only: 0,
        error_count: 0,
        elapsed_secs: 0.0,
        speed_bytes_per_sec: 0.0,
    }
}

async fn assert_terminal_path_discards_residual(normal_completion: bool) {
    let dest_dir = tempdir().unwrap();
    let dest = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (incoming_tx, incoming_rx) = mpsc::channel(2);
    if normal_completion {
        incoming_tx
            .send(SenderMsg::FileListDone { pages: 0, entries: 0 })
            .await
            .unwrap();
        incoming_tx.send(SenderMsg::TransferDone).await.unwrap();
    }
    drop(incoming_tx);
    let transport = RecordingReceiverTransport {
        incoming: TokioMutex::new(incoming_rx),
        sent: TokioMutex::new(Vec::new()),
        fail_credit: false,
        closed: AtomicBool::new(false),
    };
    let progress = Arc::new(ReceiverProgress::new());
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(8).unwrap();
    state.credit.accepted(&transport, 1).await.unwrap();

    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        dest,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        progress,
    );
    let result = session.run_with_state(&transport, progress_rx, &mut state).await;
    if normal_completion {
        result.unwrap();
    } else {
        assert!(result.is_err());
    }

    // 1 residual byte must have been discarded. Otherwise 1 + 3 reaches
    // the half-window threshold and emits a CreditGrant here.
    state.credit.accepted(&transport, 3).await.unwrap();
    assert!(
        !transport
            .sent
            .lock()
            .await
            .iter()
            .any(|message| matches!(message, ReceiverMsg::CreditGrant { .. }))
    );
}

#[tokio::test]
async fn failed_credit_delivery_cancels_and_joins_direct_disk_work() {
    let root = tempdir().unwrap();
    fs::write(root.path().join("file"), b"AAAABBBB").unwrap();
    let dest = Arc::new(
        create_storage(root.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let source_root = tempdir().unwrap();
    fs::write(source_root.path().join("file"), b"AAAAXXXX").unwrap();
    let source = create_storage(source_root.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let entry = Arc::new(
        observe_path(source.storage(), std::path::Path::new("file"))
            .await
            .unwrap(),
    );
    let (incoming_tx, incoming_rx) = mpsc::channel(3);
    incoming_tx
        .send(SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![NdxEntry {
                ndx: 0,
                entry: entry.clone().into(),
            }],
            subdirs: Vec::new(),
            gap_ndx: 1,
        }))
        .await
        .unwrap();
    incoming_tx.send(SenderMsg::FileBegin { ndx: 0 }).await.unwrap();
    incoming_tx
        .send(SenderMsg::FileData {
            ndx: 0,
            chunk: DataChunk {
                offset: 0,
                data: Bytes::from_static(b"AAAAXXXX"),
            },
        })
        .await
        .unwrap();
    let transport = RecordingReceiverTransport {
        incoming: TokioMutex::new(incoming_rx),
        sent: TokioMutex::new(Vec::new()),
        fail_credit: true,
        closed: AtomicBool::new(false),
    };
    let mut config = session_config();
    config.transfer_mode = TransferMode::Direct;
    let progress = Arc::new(ReceiverProgress::new());
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(2).unwrap();
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        dest.clone(),
        config,
        FeatureFlags::current(),
        u64::MAX,
        progress.clone(),
    );
    let result = timeout(
        Duration::from_secs(1),
        session.run_with_state(&transport, progress_rx, &mut state),
    )
    .await
    .unwrap();
    drop(session);
    assert!(result.is_err());
    assert!(transport.closed.load(Ordering::SeqCst));
    assert_eq!(Arc::strong_count(&dest), 1, "返回前必须等待落盘任务释放目标");
    assert_eq!(progress.files_transferred.load(Ordering::Relaxed), 0);
    assert_eq!(fs::read(root.path().join("file")).unwrap(), b"AAAABBBB");
}

#[tokio::test]
async fn normal_completion_discards_residual_credit() {
    assert_terminal_path_discards_residual(true).await;
}

#[tokio::test]
async fn abrupt_close_discards_residual_credit() {
    assert_terminal_path_discards_residual(false).await;
}

fn nas_entry(_name: &str, relative_path: PathBuf, is_dir: bool) -> Arc<ObservedEntry> {
    Arc::new({
        let fixture_path: std::path::PathBuf = relative_path;
        observation(
            BackendKind::Nfs,
            fixture_path,
            if is_dir {
                EntryKind::Directory
            } else if false {
                EntryKind::Symlink
            } else {
                EntryKind::File
            },
            0,
            [0, 0, 0],
            Some(OwnershipMode {
                mode: if is_dir { 0o755 } else { 0o644 },
                uid: 0u32,
                gid: 0u32,
            }),
            None,
            None,
            None,
        )
    })
}

#[test]
fn session_interleaves_progress_and_waits_for_durable_outcome_after_transfer_done() {
    Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            wait_for_slow_publication(TransferMode::Direct).await;
            wait_for_slow_publication(TransferMode::Checkpoint).await;
        });
}

async fn wait_for_slow_publication(transfer_mode: TransferMode) {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = Bytes::from_static(b"session seam characterization");
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();

    let src_storage = create_storage(src_dir.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    #[cfg(target_os = "linux")]
    {
        src_storage
            .storage()
            .metadata()
            .unwrap()
            .apply(
                &StoragePath::new("a.txt").unwrap(),
                MetadataMutation::Acl(test_file_acl()),
                CancellationToken::new(),
            )
            .await
            .unwrap();
    }
    let walk = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        cfg!(target_os = "linux"),
    )
    .unwrap();
    let page = match walk.next().await {
        Some(NdxEvent::Page(page, _)) => page,
        Some(NdxEvent::Error { path, reason }) => panic!("listing failed for {path}: {reason}"),
        other => panic!("expected one file page, got {other:?}"),
    };
    let ndx = page.files[0].ndx;

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let progress = Arc::new(ReceiverProgress::new());
    let (progress_tx, progress_rx) = mpsc::channel(1);
    progress_tx.send(progress_snapshot()).await.unwrap();
    drop(progress_tx);

    let session = RemoteReceiverSession::new(
        Duration::from_millis(400),
        dest_storage.clone(),
        SessionConfig {
            enable_acl: cfg!(target_os = "linux"),
            transfer_mode,
            ..session_config()
        },
        FeatureFlags::current(),
        u64::MAX,
        progress,
    );
    let session_handle = tokio::spawn(async move { session.run(&receiver_transport, progress_rx).await });

    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();
    let mut saw_progress = false;
    let mut saw_request = false;
    while !saw_progress || !saw_request {
        match sender_transport.recv().await {
            Some(ReceiverMsg::Progress(snapshot)) => {
                saw_progress = true;
                assert_eq!(snapshot.receiver_id, "characterization");
            }
            Some(ReceiverMsg::TransferRequest {
                ndx: requested,
                decision,
            }) => {
                assert_eq!(requested, ndx);
                assert_eq!(decision, TransferDecision::FullTransfer);
                saw_request = true;
            }
            other => panic!("expected progress or transfer request, got {other:?}"),
        }
    }

    sender_transport
        .send(SenderMsg::FileListDone { pages: 1, entries: 1 })
        .await
        .unwrap();
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::RequestsDone)));
    sender_transport.send(SenderMsg::FileBegin { ndx }).await.unwrap();

    // 模拟提前到达的终态。只有目标发布并完成属性操作后才允许确认。
    sender_transport.send(SenderMsg::TransferDone).await.unwrap();
    sleep(Duration::from_millis(50)).await;
    assert!(
        !session_handle.is_finished(),
        "TransferDone must not end a session with pending data"
    );

    // 整体传输超过一次空闲预算，连续数据块仍应刷新等待时限。
    for offset in 0..6 {
        sleep(Duration::from_millis(80)).await;
        sender_transport
            .send(SenderMsg::FileData {
                ndx,
                chunk: DataChunk {
                    offset: offset as u64,
                    data: content.slice(offset..offset + 1),
                },
            })
            .await
            .unwrap();
    }

    // 暂停唯一的阻塞工作线程，让本地落盘落后于 EOF。
    let (release, wait) = std::sync::mpsc::channel();
    let (started, ready) = oneshot::channel();
    let gate = task::spawn_blocking(move || {
        started.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(3)).unwrap();
    });
    ready.await.unwrap();
    sender_transport
        .send(SenderMsg::FileData {
            ndx,
            chunk: DataChunk {
                offset: 6,
                data: content.slice(6..),
            },
        })
        .await
        .unwrap();
    sender_transport
        .send(SenderMsg::EndOfFile { ndx, source_hash: None })
        .await
        .unwrap();

    assert!(
        timeout(Duration::from_millis(50), sender_transport.recv())
            .await
            .is_err()
    );
    if transfer_mode == TransferMode::Checkpoint {
        assert!(!dest_dir.path().join("a.txt").exists());
    }
    release.send(()).unwrap();
    gate.await.unwrap();
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::Success { ndx: completed }) if completed == ndx));
    #[cfg(target_os = "linux")]
    {
        let plan = ObservationPlan::default().with_acl(ObservationMode::BestEffort);
        let dest = observe_path_with_plan(dest_storage.storage(), Path::new("a.txt"), plan)
            .await
            .unwrap();
        assert_eq!(dest.metadata().acl().value(), Some(&test_file_acl()));
    }
    timeout(Duration::from_secs(2), session_handle)
        .await
        .expect("session should finish after durable outcome")
        .unwrap()
        .unwrap();
    assert_eq!(fs::read(dest_dir.path().join("a.txt")).unwrap(), content);
}

#[tokio::test]
async fn session_with_no_requested_transfers_finishes_after_transfer_done() {
    let dest_dir = tempdir().unwrap();
    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        dest_storage,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let session_handle = tokio::spawn(async move { session.run(&receiver_transport, progress_rx).await });

    sender_transport
        .send(SenderMsg::FileListDone { pages: 0, entries: 0 })
        .await
        .unwrap();
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::RequestsDone)));
    sender_transport.send(SenderMsg::TransferDone).await.unwrap();

    timeout(Duration::from_secs(2), session_handle)
        .await
        .expect("empty session should finish after TransferDone")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn session_creates_directory_and_symlink_and_acknowledges_both() {
    let src = tempdir().unwrap();
    let dest = tempdir().unwrap();
    let directory_path = PathBuf::from("sub");
    let link_path = PathBuf::from("link.txt");
    let target = PathBuf::from("target.txt");
    fs::create_dir(src.path().join(&directory_path)).unwrap();
    fs::set_permissions(src.path().join(&directory_path), Permissions::from_mode(0o755)).unwrap();
    symlink(&target, src.path().join(&link_path)).unwrap();

    let source = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
    let directory = Arc::new(observe_path(source.storage(), &directory_path).await.unwrap());
    let link = Arc::new(observe_path(source.storage(), &link_path).await.unwrap());
    let destination = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = create_in_process_pair();
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        destination,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );

    let ndx = 0;
    for message in [
        SenderMsg::CreateDir { entry: directory },
        SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: ndx,
            files: vec![NdxEntry {
                ndx,
                entry: link.clone().into(),
            }],
            subdirs: Vec::new(),
            gap_ndx: ndx + 1,
        }),
        SenderMsg::FileListDone { pages: 1, entries: 1 },
        SenderMsg::CreateSymlink {
            ndx,
            target: target.clone(),
        },
        SenderMsg::TransferDone,
    ] {
        sender.send(message).await.unwrap();
    }
    timeout(Duration::from_secs(2), session.run(&receiver, progress_rx))
        .await
        .unwrap()
        .unwrap();
    receiver.close().await.unwrap();

    assert!(matches!(sender.recv().await, Some(ReceiverMsg::EntrySuccess { entry })
        if entry.get_relative_path() == directory_path));
    assert!(
        matches!(sender.recv().await, Some(ReceiverMsg::TransferRequest { ndx: requested, decision: TransferDecision::FullTransfer })
        if requested == ndx)
    );
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::RequestsDone)));
    assert!(
        matches!(sender.recv().await, Some(ReceiverMsg::Success { ndx: confirmed })
        if confirmed == ndx)
    );

    let directory_metadata = fs::metadata(dest.path().join(directory_path)).unwrap();
    assert!(directory_metadata.is_dir());
    assert_eq!(directory_metadata.permissions().mode() & 0o777, 0o755);
    let link = dest.path().join(link_path);
    let metadata = fs::symlink_metadata(&link).unwrap();
    assert!(metadata.file_type().is_symlink());
    let owner = fs::metadata(dest.path()).unwrap();
    assert_eq!((metadata.uid(), metadata.gid()), (owner.uid(), owner.gid()));
    assert_eq!(fs::read_link(link).unwrap(), target);
}

#[tokio::test]
async fn metadata_only_failure_reports_error_without_success_confirmation() {
    let source_root = tempdir().unwrap();
    let target_root = tempdir().unwrap();
    fs::write(source_root.path().join("missing"), b"source").unwrap();
    let source = create_storage(source_root.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let target = create_storage(target_root.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let entry = Arc::new(
        observe_path(source.storage(), std::path::Path::new("missing"))
            .await
            .unwrap(),
    )
    .into();
    let (_sender, receiver) = create_in_process_pair();
    let progress = Arc::new(ReceiverProgress::new());
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        Arc::new(target),
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        progress.clone(),
    );
    let mut state = RemoteSessionState::default();
    let reply = session
        .handle_base_classification(
            &receiver,
            &mut state,
            &mpsc::channel(1).0,
            &NdxEntry { ndx: 0, entry },
            TransferDecision::MetadataOnly,
        )
        .await
        .unwrap();
    assert!(matches!(reply, Some(ReceiverMsg::Error { ndx:0, reason }) if !reason.is_empty()));
    assert_eq!(progress.metadata_only.load(Ordering::Relaxed), 0);
    assert_eq!(progress.error_count.load(Ordering::Relaxed), 1);
    assert_eq!(state.counts(), (0, 0));
    assert!(!target_root.path().join("missing").exists());
}

#[tokio::test]
async fn mixed_page_base_classifications_share_session_state_and_observable_outputs() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("full.txt"), b"new").unwrap();
    fs::write(src_dir.path().join("meta.txt"), b"same meta content").unwrap();
    fs::write(src_dir.path().join("skip.txt"), b"same skip content").unwrap();
    fs::write(dest_dir.path().join("meta.txt"), b"same meta content").unwrap();
    fs::write(dest_dir.path().join("skip.txt"), b"same skip content").unwrap();
    fs::set_permissions(dest_dir.path().join("meta.txt"), Permissions::from_mode(0o600)).unwrap();

    let src_storage = create_storage(src_dir.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let walk = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let page = match walk.next().await {
        Some(NdxEvent::Page(page, _)) => page,
        other => panic!("expected mixed file page, got {other:?}"),
    };
    assert_eq!(page.files.len(), 3);

    let dest_storage = create_storage(dest_dir.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let progress = Arc::new(ReceiverProgress::new());
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        Arc::new(dest_storage),
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        progress.clone(),
    );
    let mut state = RemoteSessionState::default();
    state.ingest_page(&page).unwrap();

    for indexed in &page.files {
        let decision = match indexed.entry.get_name() {
            "full.txt" => TransferDecision::FullTransfer,
            "meta.txt" => TransferDecision::MetadataOnly,
            "skip.txt" => TransferDecision::Skip,
            other => panic!("unexpected entry {other}"),
        };
        if let Some(reply) = session
            .handle_base_classification(&receiver_transport, &mut state, &mpsc::channel(1).0, indexed, decision)
            .await
            .unwrap()
        {
            receiver_transport.send(reply).await.unwrap();
        } else {
            assert!(
                session
                    .request_file(
                        &receiver_transport,
                        &mut state,
                        &mpsc::channel(1).0,
                        indexed,
                        decision,
                        0,
                        &mut ReceiverEvents {
                            acknowledgements: mpsc::unbounded_channel().1,
                            progress: mpsc::channel(1).1
                        },
                    )
                    .await
                    .unwrap()
            );
        }
    }

    let mut saw_full = false;
    let mut saw_metadata = false;
    let mut saw_skip = false;
    for _ in 0..3 {
        match sender_transport.recv().await {
            Some(ReceiverMsg::TransferRequest {
                decision: TransferDecision::FullTransfer,
                ..
            }) => saw_full = true,
            Some(ReceiverMsg::ClassifiedObservation {
                decision: TransferDecision::MetadataOnly,
                ..
            }) => saw_metadata = true,
            Some(ReceiverMsg::ClassifiedObservation {
                decision: TransferDecision::Skip,
                ..
            }) => saw_skip = true,
            other => panic!("unexpected base classification output: {other:?}"),
        }
    }

    assert!(saw_full && saw_metadata && saw_skip);
    assert_eq!(state.indexed_len(), 3);
    assert_eq!(state.counts(), (0, 1));
    assert_eq!(progress.metadata_only.load(Ordering::Relaxed), 1);
    assert_eq!(progress.files_skipped.load(Ordering::Relaxed), 1);
    assert_eq!(
        fs::metadata(dest_dir.path().join("meta.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o644
    );
    assert_eq!(
        fs::read(dest_dir.path().join("skip.txt")).unwrap(),
        b"same skip content"
    );
}

#[tokio::test]
async fn delta_basis_read_failure_falls_back_to_full_request() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("changed.txt"), b"changed content").unwrap();
    let src_storage = create_storage(src_dir.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let walk = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let page = match walk.next().await {
        Some(NdxEvent::Page(page, _)) => page,
        other => panic!("expected changed file page, got {other:?}"),
    };
    let indexed = &page.files[0];
    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let mut state = RemoteSessionState::default();

    assert!(
        RemoteReceiverSession::new(
            Duration::from_secs(3),
            dest_storage,
            session_config(),
            FeatureFlags::current(),
            u64::MAX,
            Arc::new(ReceiverProgress::default())
        )
        .request_file(
            &receiver_transport,
            &mut state,
            &mpsc::channel(1).0,
            indexed,
            TransferDecision::DeltaTransfer,
            0,
            &mut ReceiverEvents {
                acknowledgements: mpsc::unbounded_channel().1,
                progress: mpsc::channel(1).1
            },
        )
        .await
        .unwrap()
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::TransferRequest {
            ndx,
            decision: TransferDecision::DeltaTransfer,
        }) if ndx == indexed.ndx
    ));
    assert_eq!(state.counts(), (0, 1));
}

#[tokio::test]
async fn unsafe_subdirectory_is_rejected_before_storage_mutation() {
    let dest_dir = tempdir().unwrap();
    let (session, _, _) = backpressured_session(dest_dir.path()).await.unwrap();
    let escape_name = format!("deepsync-unsafe-{}", std::process::id());
    let escape_path = PathBuf::from("..").join(&escape_name);
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        files: vec![],
        subdirs: vec![NdxEntry {
            ndx: 0,
            entry: nas_entry(&escape_name, escape_path, true).into(),
        }],
        gap_ndx: -1,
    };
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let mut state = RemoteSessionState::default();
    let mut dest_index = DestIndex::new();

    session
        .handle_directory_lifecycle(
            &receiver_transport,
            &mut state,
            &page,
            &mut dest_index,
            &mpsc::channel(1).0,
        )
        .await
        .unwrap();

    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::EntryError { .. })
    ));
    assert!(!dest_dir.path().parent().unwrap().join(escape_name).exists());
}

#[tokio::test]
async fn orphan_part_file_is_preserved_when_target_deletion_is_enabled() {
    let dest_dir = tempdir().unwrap();
    let part_name = "keep.txt.deepsync-part";
    fs::write(dest_dir.path().join(part_name), b"partial").unwrap();
    let dest_storage = create_storage(dest_dir.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        files: vec![],
        subdirs: vec![],
        gap_ndx: -1,
    };
    let (_sender_transport, receiver_transport) = create_in_process_pair();
    let mut state = RemoteSessionState::default();
    let mut dest_index = DestIndex::new();
    dest_index.insert(nas_entry(part_name, PathBuf::from(part_name), false));

    let mut config = session_config();
    config.delete_target = true;
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        Arc::new(dest_storage),
        config,
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    session
        .classify_page(
            &receiver_transport,
            &mut state,
            &page,
            &mut dest_index,
            false,
            &mpsc::channel(1).0,
            &mut ReceiverEvents {
                acknowledgements: mpsc::unbounded_channel().1,
                progress: mpsc::channel(1).1,
            },
        )
        .await
        .unwrap();

    assert!(dest_dir.path().join(part_name).exists());
}

#[tokio::test]
async fn full_state_routes_valid_sequence_and_rejects_malformed_order() {
    let entry = nas_entry("file.txt", PathBuf::from("file.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();

    assert!(matches!(
        state
            .push_full_chunk(
                &dc_tx,
                1,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"invalid"),
                },
            )
            .await,
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert!(dc_rx.try_recv().is_err());

    assert!(state.begin_full(&dc_tx, 7, entry.clone().into()).await.unwrap());
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::FileBegin { ndx: 7, .. })
    ));
    assert!(matches!(
        state.begin_full(&dc_tx, 8, entry.clone().into()).await,
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert!(dc_rx.try_recv().is_err());

    assert!(
        state
            .push_full_chunk(
                &dc_tx,
                7,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"valid"),
                },
            )
            .await
            .unwrap()
    );
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileChunk { .. })));
    assert!(state.commit_full(&dc_tx, 7, &entry, &None).await.unwrap());
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::FileCommit { ndx: 7, .. })
    ));
    assert!(!state.commit_full(&dc_tx, 7, &entry, &None).await.unwrap());

    state.abort_active_file(&dc_tx).await;
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::AbortFile)));
}

#[tokio::test]
async fn slow_publication_admits_next_file_only_after_terminal_ack() -> Result<()> {
    let root = tempdir()?;
    let dest = Arc::new(create_storage(root.path().to_str().unwrap(), None, true).await?);
    let mut session = RemoteReceiverSession::new(
        Duration::from_millis(100),
        dest,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    session.publication_wait_budget_override = Some(Duration::from_millis(400));
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: 2,
        subdirs: vec![],
        files: vec![
            NdxEntry {
                ndx: 0,
                entry: nas_entry("one", PathBuf::from("one"), false).into(),
            },
            NdxEntry {
                ndx: 1,
                entry: nas_entry("two", PathBuf::from("two"), false).into(),
            },
        ],
    };
    let (sender, receiver) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let (ack_tx, ack_rx) = mpsc::unbounded_channel();
    let (progress_tx, progress_rx) = mpsc::channel(1);
    let mut events = ReceiverEvents {
        acknowledgements: ack_rx,
        progress: progress_rx,
    };
    let mut state = RemoteSessionState::default();
    state.ingest_page(&page)?;
    let requests = async {
        for entry in &page.files {
            assert!(
                session
                    .request_file(
                        &receiver,
                        &mut state,
                        &dc_tx,
                        entry,
                        TransferDecision::FullTransfer,
                        0,
                        &mut events
                    )
                    .await?
            );
        }
        Ok::<_, AppError>(())
    };
    let peer = async {
        for ndx in 0..2 {
            assert!(
                matches!(sender.recv().await, Some(ReceiverMsg::TransferRequest { ndx: received, .. }) if received == ndx)
            );
            sender.send(SenderMsg::FileBegin { ndx }).await.unwrap();
            sender
                .send(SenderMsg::EndOfFile { ndx, source_hash: None })
                .await
                .unwrap();
            assert!(
                matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { ndx: received, .. }) if received == ndx)
            );
            assert!(
                matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileCommit { ndx: received, .. }) if received == ndx)
            );
            assert!(
                matches!(sender.recv().await, Some(ReceiverMsg::FileFinalizing { ndx: received, budget_millis: 500 }) if received == ndx)
            );
            progress_tx.send(progress_snapshot()).await.unwrap();
            assert!(matches!(sender.recv().await, Some(ReceiverMsg::Progress(_))));
            assert!(timeout(Duration::from_millis(150), sender.recv()).await.is_err());
            ack_tx
                .send(DcAck {
                    ndx,
                    outcome: FileOutcome::Success,
                })
                .unwrap();
            assert!(matches!(sender.recv().await, Some(ReceiverMsg::Success { ndx: received }) if received == ndx));
        }
    };
    let (result, ()) = timeout(Duration::from_secs(3), async { tokio::join!(requests, peer) })
        .await
        .unwrap();
    result?;
    assert_eq!(state.counts(), (2, 2));
    Ok(())
}

#[tokio::test]
async fn delta_state_routes_tokens_and_rejects_interleaved_indexes() {
    let entry = nas_entry("file.txt", PathBuf::from("file.txt"), false);
    let other = nas_entry("other.txt", PathBuf::from("other.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();

    assert!(state.push_delta_match(&dc_tx, 7, &entry, 3).await.unwrap());
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaBegin { ndx: 7, .. })
    ));
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaMatch { block_index: 3, .. })
    ));

    assert!(matches!(
        state
            .push_delta_data(&dc_tx, 8, &other, Bytes::from_static(b"interleaved"))
            .await,
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert!(dc_rx.try_recv().is_err());

    assert!(state.commit_delta(&dc_tx, 7, &entry, &None).await.unwrap());
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaCommit { ndx: 7, .. })
    ));
}

#[tokio::test]
async fn delta_state_lazily_begins_zero_token_commit() {
    let entry = nas_entry("empty.txt", PathBuf::from("empty.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();

    assert!(state.commit_delta(&dc_tx, 9, &entry, &None).await.unwrap());
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaBegin { ndx: 9, .. })
    ));
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaCommit { ndx: 9, .. })
    ));

    assert!(state.begin_full(&dc_tx, 10, entry.clone().into()).await.unwrap());
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { .. })));
    assert!(matches!(
        state
            .push_delta_data(&dc_tx, 10, &entry, Bytes::from_static(b"invalid"))
            .await,
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert!(dc_rx.try_recv().is_err());
}

#[tokio::test]
async fn accepted_delta_literal_uses_the_same_credit_transition_as_full_data() {
    let entry = nas_entry("delta.txt", PathBuf::from("delta.txt"), false);
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(2);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(4).unwrap();

    assert!(
        state
            .accept_delta_data(&receiver_transport, &dc_tx, 7, &entry, Bytes::from_static(b"ab"),)
            .await
            .unwrap()
    );
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaBegin { ndx: 7, .. })
    ));
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::DeltaData { .. })));
    assert!(
        timeout(Duration::from_millis(20), sender_transport.recv())
            .await
            .is_err(),
        "flow-control grants must not escape the in-process adapter"
    );
}

#[tokio::test]
async fn failed_full_chunk_enqueue_returns_no_credit() {
    let entry = nas_entry("file.txt", PathBuf::from("file.txt"), false);
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(2).unwrap();
    assert!(state.begin_full(&dc_tx, 1, entry.clone().into()).await.unwrap());
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { .. })));
    drop(dc_rx);

    assert!(matches!(
        state
            .accept_full_chunk(
                &receiver_transport,
                &dc_tx,
                1,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"ab"),
                },
            )
            .await,
        Err(AppError::CopyError(_))
    ));
    assert!(
        timeout(Duration::from_millis(20), sender_transport.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn slow_bounded_sink_stops_accepting_additional_payloads_until_capacity_returns() {
    let entry = nas_entry("slow.bin", PathBuf::from("slow.bin"), false);
    let (_sender_transport, receiver_transport) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    assert!(state.begin_full(&dc_tx, 1, entry.clone().into()).await.unwrap());
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { .. })));

    assert!(
        state
            .accept_full_chunk(
                &receiver_transport,
                &dc_tx,
                1,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"a"),
                },
            )
            .await
            .unwrap()
    );

    let blocked = tokio::spawn(async move {
        state
            .accept_full_chunk(
                &receiver_transport,
                &dc_tx,
                1,
                DataChunk {
                    offset: 1,
                    data: Bytes::from_static(b"b"),
                },
            )
            .await
    });
    task::yield_now().await;
    assert!(
        !blocked.is_finished(),
        "a full bounded sink must stop accepting additional payloads"
    );

    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileChunk { .. })));
    assert!(
        timeout(Duration::from_secs(1), blocked)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileChunk { .. })));
}

#[tokio::test]
async fn file_outcomes_apply_one_retry_then_one_terminal_result() {
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let progress = ReceiverProgress::default();
    let mut state = RemoteSessionState::default();

    assert!(
        !state
            .handle_file_outcome(&receiver_transport, &progress, 7, FileOutcome::HashMismatch)
            .await
            .unwrap()
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Redo { ndx: 7 })
    ));
    assert_eq!(state.counts(), (0, 0));

    assert!(
        !state
            .handle_file_outcome(&receiver_transport, &progress, 7, FileOutcome::SizeMismatch)
            .await
            .unwrap()
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Error { ndx: 7, .. })
    ));
    assert_eq!(state.counts(), (1, 0));
    assert_eq!(progress.error_count.load(Ordering::Relaxed), 1);

    assert!(
        !state
            .handle_file_outcome(
                &receiver_transport,
                &progress,
                8,
                FileOutcome::HardError("storage".into()),
            )
            .await
            .unwrap()
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Error { ndx: 8, .. })
    ));
    assert!(!state.attempts.contains_key(&8));
}

#[tokio::test]
async fn source_failure_before_file_begin_drops_late_data_stream() {
    let (dc_tx, mut dc_rx) = mpsc::channel(4);
    let mut state = RemoteSessionState::default();
    let ndx = 7;
    state.ledger.record_request(ndx);

    // QUIC control stream may deliver EntryError before the data stream's FileBegin.
    assert!(!state.handle_source_failure(&dc_tx, Some(ndx)).await);
    assert_eq!(state.counts(), (1, 1));
    assert!(
        dc_rx.try_recv().is_err(),
        "idle source failure must not enqueue a stray abort"
    );

    let entry = nas_entry("late.bin", PathBuf::from("late.bin"), false);
    assert!(!state.begin_full(&dc_tx, ndx, entry.clone().into()).await.unwrap());
    assert!(!state.commit_delta(&dc_tx, ndx, &entry, &None).await.unwrap());
    assert!(
        dc_rx.try_recv().is_err(),
        "late data messages for a terminated ndx must be dropped"
    );

    assert!(state.ledger.observe_transfer_done().unwrap());
}

#[tokio::test]
async fn finish_emits_terminal_snapshot_before_all_done() {
    let dest_dir = tempdir().unwrap();
    let dest = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let progress = Arc::new(ReceiverProgress::default());
    progress.files_transferred.store(3, Ordering::Relaxed);
    progress.error_count.store(1, Ordering::Relaxed);
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        dest,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        progress,
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();

    session.finish(&receiver_transport, Instant::now()).await.unwrap();

    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Progress(ProgressSnapshot {
            files_transferred: 3,
            error_count: 1,
            ..
        }))
    ));
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::AllDone)));
}

pub(super) fn empty_page(path: &str) -> DirPageResult {
    DirPageResult {
        dir_path: path.into(),
        ndx_start: 0,
        files: vec![],
        subdirs: vec![],
        gap_ndx: 0,
    }
}

#[tokio::test]
async fn destination_index_distinguishes_a_missing_directory_from_a_failed_listing() -> Result<()> {
    let root = tempfile::tempdir()?;
    tokio::fs::write(root.path().join("not-a-directory"), b"preserve").await?;
    let (session, _, _) = backpressured_session(root.path()).await?;
    let mut state = RemoteSessionState::default();
    let (dc_tx, _rx) = mpsc::channel(1);
    let (_sender, receiver) = create_in_process_pair();
    assert!(
        session
            .read_destination_index(&receiver, &mut state, &dc_tx, &empty_page("not-a-directory"))
            .await
            .is_err()
    );
    assert!(
        session
            .read_destination_index(&receiver, &mut state, &dc_tx, &empty_page("missing"))
            .await?
            .orphaned_entries()
            .next()
            .is_none()
    );
    assert_eq!(tokio::fs::read(root.path().join("not-a-directory")).await?, b"preserve");
    Ok(())
}

#[tokio::test]
async fn stalled_permission_read_stops_on_timeout_and_disconnect() -> Result<()> {
    use std::future::pending;

    let (sender, receiver) = create_in_process_pair();
    let stalled = wait_for_mode_confirmation(&receiver, Duration::from_millis(10), pending()).await;
    assert!(matches!(
        stalled,
        Err(AppError::RemoteSessionIdle {
            phase: "permission read"
        })
    ));

    let (result, closed) = tokio::join!(
        timeout(
            Duration::from_secs(1),
            wait_for_mode_confirmation(&receiver, Duration::from_secs(30), pending()),
        ),
        sender.close(),
    );
    closed?;
    assert!(matches!(
        result,
        Ok(Err(AppError::TransportError(TransportError::ChannelClosed)))
    ));
    Ok(())
}

#[tokio::test]
async fn disconnected_sender_stops_target_enumeration() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, _, _) = backpressured_session(root.path()).await?;
    let mut state = RemoteSessionState::default();
    let (dc_tx, _rx) = mpsc::channel(1);
    let (sender, receiver) = create_in_process_pair();
    sender.close().await?;
    let result = timeout(
        Duration::from_secs(1),
        session.read_destination_index(&receiver, &mut state, &dc_tx, &empty_page("")),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(AppError::TransportError(TransportError::ChannelClosed))
    ));
    Ok(())
}

#[tokio::test]
async fn peer_disconnect_cancels_and_joins_waiting_target_producer() -> Result<()> {
    let (sender, receiver) = create_in_process_pair();
    let (items_tx, items_rx) = async_channel::bounded(1);
    let cancel = CancellationToken::new();
    let producer_cancel = cancel.clone();
    let producer = tokio::spawn(async move {
        producer_cancel.cancelled().await;
        drop(items_tx);
    });
    let iterator = WalkDirAsyncIterator::new(items_rx).with_producer(producer, cancel.clone());
    let disconnect = tokio::spawn(async move {
        sleep(Duration::from_millis(25)).await;
        sender.close().await
    });
    let dest = tempdir()?;
    let (session, _, _) = backpressured_session(dest.path()).await?;
    let mut state = RemoteSessionState::default();
    let (dc_tx, _rx) = mpsc::channel(1);
    let result = timeout(
        Duration::from_secs(1),
        session.receive_listing(&receiver, &mut state, &dc_tx, &iterator, |_, _| true),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(AppError::TransportError(TransportError::ChannelClosed))
    ));
    assert!(cancel.is_cancelled());
    disconnect.await??;
    Ok(())
}

#[tokio::test]
async fn failed_source_or_destination_enumeration_closes_the_session_without_success() -> Result<()> {
    for source_failure in [true, false] {
        let root = tempfile::tempdir()?;
        tokio::fs::write(root.path().join("not-a-directory"), b"preserve").await?;
        let storage = Arc::new(
            create_storage_for_role(root.path().to_str().unwrap(), None, false, StorageRole::Destination).await?,
        );
        let (sender, receiver) = create_in_process_pair();
        let message = if source_failure {
            SenderMsg::FileListError {
                path: "source".into(),
                reason: "forced source listing error".into(),
            }
        } else {
            SenderMsg::FilePage(DirPageResult {
                dir_path: "not-a-directory".into(),
                ndx_start: 0,
                files: Vec::new(),
                subdirs: Vec::new(),
                gap_ndx: 0,
            })
        };
        sender.send(message).await?;
        let config = SessionConfig {
            transfer_mode: TransferMode::Direct,
            src_path: "source".into(),
            qos: None,
            peak_qos_rate: 1.0,
            iops: None,
            enable_integrity_check: false,
            enable_acl: false,
            is_source_reserved: true,
            block_size: None,
            delete_target: true,
            delta_size_threshold: None,
        };
        let progress = Arc::new(ReceiverProgress::new());
        let (_progress_tx, progress_rx) = mpsc::channel(1);
        let session = RemoteReceiverSession::new(
            Duration::from_secs(3),
            storage,
            config,
            FeatureFlags::current(),
            DEFAULT_DELTA_SIZE_THRESHOLD_BYTES,
            progress.clone(),
        );
        let peer = async {
            assert!(
                matches!(sender.recv().await, Some(ReceiverMsg::TargetPreserved { retention, .. }) if retention.target_path.is_none())
            );
            sender.close().await
        };
        let (result, closed) = timeout(Duration::from_secs(1), async {
            tokio::join!(session.run(&receiver, progress_rx), peer)
        })
        .await
        .unwrap();
        closed?;
        assert!(result.is_err());
        assert_eq!(progress.error_count.load(Ordering::Relaxed), 1);
        assert!(
            timeout(Duration::from_secs(1), sender.recv()).await.unwrap().is_none(),
            "failed enumeration must close the peer without success messages"
        );
        assert_eq!(tokio::fs::read(root.path().join("not-a-directory")).await?, b"preserve");
    }
    Ok(())
}

#[test]
fn validate_relative_path_accepts_normal_paths() {
    assert!(validate_relative_path(Path::new("a.txt")).is_ok());
    assert!(validate_relative_path(Path::new("sub/deeper/b.bin")).is_ok());
    assert!(validate_relative_path(Path::new("")).is_ok());
}

#[test]
fn validate_relative_path_rejects_parent_dir_escape() {
    assert!(validate_relative_path(Path::new("../etc/passwd")).is_err());
    assert!(validate_relative_path(Path::new("sub/../../escape")).is_err());
    assert!(validate_relative_path(Path::new("..")).is_err());
}

#[test]
fn validate_relative_path_rejects_absolute_path() {
    assert!(validate_relative_path(Path::new("/etc/passwd")).is_err());
}

// ── resolve_delta_size_threshold：delta size 门槛解析（issue #54 阶段 0） ──

#[test]
fn resolve_delta_size_threshold_none_uses_default_512mib() {
    let threshold = resolve_delta_size_threshold(&None).unwrap();
    assert_eq!(threshold, 512 * 1024 * 1024);
}

#[test]
fn resolve_delta_size_threshold_parses_valid_override() {
    let threshold = resolve_delta_size_threshold(&Some("1MiB".to_string())).unwrap();
    assert_eq!(threshold, 1024 * 1024);
}

#[test]
fn resolve_delta_size_threshold_rejects_invalid_format() {
    assert!(resolve_delta_size_threshold(&Some("not-a-size".to_string())).is_err());
}
#[tokio::test]
async fn filtered_inventory_does_not_authorize_early_deletion() -> Result<()> {
    let src = tempdir()?;
    let dst = tempdir()?;
    fs::write(src.path().join("keep.txt"), b"source")?;
    fs::write(dst.path().join("keep.txt"), b"destination")?;
    let source = create_storage(src.path().to_str().unwrap(), None, false).await?;
    let destination = Arc::new(create_storage(dst.path().to_str().unwrap(), None, true).await?);
    let pages = directory_pages(
        &source,
        WalkOptions {
            exclude_expressions: Some(parse_filter_expression(r#"name=="keep.txt""#)?),
            ..Default::default()
        },
        false,
    )?;
    let NdxEvent::Page(page, _) = pages.next().await.unwrap() else {
        panic!("no inventory page")
    };
    assert!(page.files.is_empty());
    assert!(matches!(
        pages.next().await.unwrap(),
        NdxEvent::Done { full_scope: false }
    ));
    let (_sender, receiver) = create_in_process_pair();
    let mut cfg = session_config();
    cfg.delete_target = true;
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        destination,
        cfg,
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let mut state = RemoteSessionState::default();
    let mut index = session
        .read_destination_index(&receiver, &mut state, &mpsc::channel(1).0, &page)
        .await?;
    assert_eq!(index.orphaned_entries().count(), 0);
    session
        .classify_page(
            &receiver,
            &mut state,
            &page,
            &mut index,
            false,
            &mpsc::channel(1).0,
            &mut ReceiverEvents {
                acknowledgements: mpsc::unbounded_channel().1,
                progress: mpsc::channel(1).1,
            },
        )
        .await?;
    assert!(src.path().join("keep.txt").exists());
    assert!(
        dst.path().join("keep.txt").exists(),
        "excluded destination file was deleted while source still exists"
    );
    Ok(())
}

#[tokio::test]
async fn late_listing_failure_preserves_previous_orphan() -> Result<()> {
    let dst = tempdir()?;
    fs::write(dst.path().join("old.txt"), b"old")?;
    let destination = Arc::new(create_storage(dst.path().to_str().unwrap(), None, true).await?);
    let mut cfg = session_config();
    cfg.delete_target = true;
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        destination,
        cfg,
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let (sender, receiver) = create_in_process_pair();
    let (_tx, rx) = mpsc::channel(1);
    sender
        .send(SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![],
            subdirs: vec![],
            gap_ndx: 0,
        }))
        .await?;
    sender
        .send(SenderMsg::FileListError {
            path: "later".into(),
            reason: "forced late listing failure".into(),
        })
        .await?;
    let result = timeout(Duration::from_secs(5), session.run(&receiver, rx))
        .await
        .unwrap();
    assert!(result.is_err());
    assert!(
        dst.path().join("old.txt").exists(),
        "previous target was already deleted when enumeration failed"
    );
    let mut paths = Vec::new();
    while let Some(message) = sender.recv().await {
        if let ReceiverMsg::TargetPreserved { retention, .. } = message {
            paths.push(retention.target_path);
        }
    }
    assert_eq!(paths, vec![Some("old.txt".into()), None]);
    Ok(())
}

#[tokio::test]
async fn replaced_link_with_same_raw_value_is_neither_skipped_nor_updated() -> Result<()> {
    for decision in [TransferDecision::Skip, TransferDecision::MetadataOnly] {
        let dir = tempdir()?;
        let link = dir.path().join("link");
        symlink("raw", &link)?;
        let dest = Arc::new(create_storage(dir.path().to_str().unwrap(), None, true).await?);
        let observed = Arc::new(observe_path(dest.storage(), Path::new("link")).await?);
        let mut index = DestIndex::new();
        index.insert(observed.clone());
        fs::rename(&link, dir.path().join("old"))?;
        symlink("raw", &link)?;
        let before = fs::symlink_metadata(&link)?.modified()?;
        let (_sender, receiver) = create_in_process_pair();
        let mut state = RemoteSessionState::default();
        let progress = ReceiverProgress::new();
        let item: ObservedItem = observed.into();
        let reply = state
            .verify_link(
                &receiver,
                &dest,
                &progress,
                &NdxEntry {
                    ndx: 0,
                    entry: item.clone(),
                },
                decision,
                index.observed(&item.entry).unwrap(),
            )
            .await?;
        assert!(matches!(reply, ReceiverMsg::Error { ndx:0, reason } if !reason.is_empty()));
        assert_eq!(progress.files_skipped.load(Ordering::Relaxed), 0);
        assert_eq!(progress.metadata_only.load(Ordering::Relaxed), 0);
        assert_eq!(fs::symlink_metadata(&link)?.modified()?, before);
        assert!(!state.ledger.successful());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn link_skip_rejects_metadata_changes_on_the_same_inode() -> Result<()> {
    let dir = tempdir()?;
    symlink("raw", dir.path().join("link"))?;
    let dest = create_storage(dir.path().to_str().unwrap(), None, true).await?;
    let entry = Arc::new(observe_path(dest.storage(), Path::new("link")).await?);
    let mut index = DestIndex::new();
    index.insert(entry.clone());
    copy_metadata::apply_link_metadata(
        dest.storage(),
        entry.path(),
        entry.identity_key(),
        None,
        Some(StorageTimestamp::new(1_000_000_000, TimePrecision::Seconds).unwrap()),
        &CancellationToken::new(),
    )
    .await?;
    let (_sender, receiver) = create_in_process_pair();
    let item: ObservedItem = entry.into();
    let mut state = RemoteSessionState::default();
    let reply = state
        .verify_link(
            &receiver,
            &dest,
            &ReceiverProgress::new(),
            &NdxEntry {
                ndx: 0,
                entry: item.clone(),
            },
            TransferDecision::Skip,
            index.observed(&item.entry).unwrap(),
        )
        .await?;
    assert!(matches!(reply, ReceiverMsg::Error { ndx:0, reason } if !reason.is_empty()));
    assert!(!state.ledger.successful());
    Ok(())
}

struct WaitingNamespace {
    inner: Arc<dyn Namespace>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Namespace for WaitingNamespace {
    fn list(&self, request: ListRequest) -> ListingStream {
        if request.path.as_str() == "old/sub" {
            let entered = self.entered.clone();
            let release = self.release.clone();
            return ListingStream::from_producer(request.path, move |_| async move {
                entered.notify_one();
                release.notified().await;
            });
        }
        self.inner.list(request)
    }
    async fn stat(&self, path: &StoragePath, fresh: bool) -> std::result::Result<SourceDescriptor, StorageRoleFailure> {
        if path.as_str() == "unreadable" {
            let error = EntryOperationFailure::new(
                path.clone(),
                Operation::Observe,
                FailureClass::PermissionDenied,
                Transience::Permanent,
                "stat denied",
            )
            .unwrap();
            return Err(StorageRoleFailure::Entry(error));
        }
        if path.as_str() == "metadata" {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.stat(path, fresh).await
    }
    async fn purge_observed(
        &self, entry: &ObservedEntry, cancel: CancellationToken,
    ) -> std::result::Result<PurgeOutcome, PurgeFailure> {
        match entry.path().as_str() {
            "removed" => {
                self.inner.purge_observed(entry, cancel).await?;
            }
            "retained" | "unreadable" => {}
            _ => return self.inner.purge_observed(entry, cancel).await,
        }
        let error = EntryOperationFailure::new(
            entry.path().clone(),
            Operation::Namespace,
            FailureClass::Timeout,
            Transience::Unknown,
            "purge reply lost",
        )
        .unwrap();
        Err(StorageRoleFailure::Entry(error).into())
    }
    async fn delete(&self, path: &StoragePath) -> std::result::Result<(), StorageRoleFailure> {
        self.entered.notify_one();
        self.release.notified().await;
        self.inner.delete(path).await
    }
    async fn create_directory(&self, path: &StoragePath) -> std::result::Result<(), StorageRoleFailure> {
        if path.as_str() == "first" {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.create_directory(path).await
    }
    async fn create_symlink(&self, request: CreateSymlinkRequest) -> std::result::Result<(), StorageRoleFailure> {
        self.inner.create_symlink(request).await
    }
}

#[tokio::test]
async fn symlink_disconnect_joins_delete_without_starting_create() {
    disconnect_during_mutation("link").await;
}

#[tokio::test]
async fn symlink_disconnect_joins_mkdir_without_creating_next_level() {
    disconnect_during_mutation("first/second/link").await;
}

fn gate_namespace(destination: &mut StorageContext) -> Arc<WaitingNamespace> {
    let original = destination.storage();
    let gate = Arc::new(WaitingNamespace {
        inner: original.namespace().unwrap(),
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    });
    destination.roles = StorageBuilder::new(original.identity().clone(), original.capabilities().clone())
        .read_source(original.read_source().unwrap())
        .namespace(gate.clone())
        .staged_destination(original.staged_destination().unwrap())
        .metadata(original.metadata().unwrap())
        .build()
        .unwrap();
    gate
}

#[tokio::test]
async fn mirror_rechecks_target_after_lost_purge_reply() -> Result<()> {
    let root = tempdir()?;
    let mut dest = create_storage(root.path().to_str().unwrap(), None, true).await?;
    let mut plan = MirrorPlan::default();
    plan.observe(&empty_page(""))?;
    let names = ["removed", "retained", "unreadable"];
    for name in names {
        fs::write(root.path().join(name), b"old")?;
        plan.push(&Arc::new(observe_path(dest.storage(), Path::new(name)).await?));
    }
    plan.close(1, 0, 0)?;
    gate_namespace(&mut dest);
    let (sender, receiver) = create_in_process_pair();
    for name in names.into_iter().rev() {
        sender
            .send(SenderMsg::SourceStatus {
                path: name.into(),
                absent: true,
            })
            .await?;
    }
    plan.execute(
        &receiver,
        &dest,
        true,
        true,
        &CancellationToken::new(),
        Duration::from_secs(1),
    )
    .await?;
    receiver.close().await?;
    assert!(!root.path().join("removed").exists());
    assert!(root.path().join("retained").exists());
    for name in names.into_iter().rev() {
        assert!(matches!(sender.recv().await, Some(ReceiverMsg::CheckSource { path }) if path == name));
        match name {
            "removed" => assert!(matches!(
                sender.recv().await,
                Some(ReceiverMsg::Classified {
                    decision: TransferDecision::Deleted,
                    ..
                })
            )),
            "retained" => {
                assert!(matches!(sender.recv().await, Some(ReceiverMsg::EntryError { .. })));
                assert!(matches!(sender.recv().await, Some(ReceiverMsg::TargetPreserved { .. })));
            }
            _ => assert!(
                matches!(sender.recv().await, Some(ReceiverMsg::EntryError { reason, .. }) if reason.contains("结果未知"))
            ),
        }
    }
    assert!(sender.recv().await.is_none());
    Ok(())
}

async fn disconnect_during_mutation(name: &str) {
    let src = tempdir().unwrap();
    let dest = tempdir().unwrap();
    fs::create_dir_all(src.path().join(name).parent().unwrap()).unwrap();
    symlink("target", src.path().join(name)).unwrap();
    let source = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
    let entry = Arc::new(observe_path(source.storage(), Path::new(name)).await.unwrap());
    let mut destination = create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap();
    let gate = gate_namespace(&mut destination);
    let (sender, receiver) = create_in_process_pair();
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        Arc::new(destination),
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let path = dest.path().join(name);
    if name == "link" {
        fs::write(&path, b"old").unwrap();
    }
    let ndx = 0;
    for message in [
        SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: ndx,
            files: vec![NdxEntry {
                ndx,
                entry: entry.into(),
            }],
            subdirs: Vec::new(),
            gap_ndx: ndx + 1,
        }),
        SenderMsg::FileListDone { pages: 1, entries: 1 },
        SenderMsg::CreateSymlink {
            ndx,
            target: "target".into(),
        },
    ] {
        sender.send(message).await.unwrap();
    }
    let mut run = std::pin::pin!(session.run(&receiver, progress_rx));
    tokio::select! {
        () = gate.entered.notified() => {},
        result = &mut run => panic!("未进入写入阶段 {result:?}"),
        () = sleep(Duration::from_secs(3)) => panic!("等待写入超时"),
    }
    sender.close().await.unwrap();
    gate.release.notify_one();
    assert!(timeout(Duration::from_secs(2), run).await.unwrap().is_err());
    if name != "link" {
        assert!(dest.path().join("first").is_dir());
        assert!(!dest.path().join("first/second").exists());
    }
    assert_eq!(
        fs::symlink_metadata(path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
}

#[tokio::test]
async fn link_requests_stop_at_pending_entry_limit() -> Result<()> {
    assert_link_limit("raw", 65_536).await
}

async fn assert_link_limit(target: &str, expected: i32) -> Result<()> {
    let dir = tempdir()?;
    symlink(target, dir.path().join("link"))?;
    let dest = Arc::new(create_storage(dir.path().to_str().unwrap(), None, true).await?);
    let observed = Arc::new(observe_path(dest.storage(), Path::new("link")).await?);
    let mut index = DestIndex::new();
    index.insert(observed.clone());
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        dest,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let (sender, receiver) = create_in_process_pair();
    let mut state = RemoteSessionState::default();
    for ndx in 0..=expected {
        let page = DirPageResult {
            dir_path: String::new(),
            ndx_start: ndx,
            files: vec![NdxEntry {
                ndx,
                entry: observed.clone().into(),
            }],
            subdirs: vec![],
            gap_ndx: -1,
        };
        let result = session
            .classify_page(
                &receiver,
                &mut state,
                &page,
                &mut index,
                false,
                &mpsc::channel(1).0,
                &mut ReceiverEvents {
                    acknowledgements: mpsc::unbounded_channel().1,
                    progress: mpsc::channel(1).1,
                },
            )
            .await;
        if let Err(error) = result {
            assert!(error.to_string().contains("Pending link"), "{error}");
            assert!(ndx > 0);
            if target == "raw" {
                assert_eq!(ndx, expected);
            }
            return Ok(());
        }
        assert!(matches!(
            sender.recv().await,
            Some(ReceiverMsg::TransferRequest {
                decision: TransferDecision::Skip,
                ..
            })
        ));
    }
    panic!("unbounded link requests")
}

#[tokio::test]
async fn link_requests_stop_at_pending_byte_limit() -> Result<()> {
    // 49,251 项单是链接原值就超过 48 MiB；此时还远未达到条数上限。
    assert_link_limit(&"x".repeat(1023), 49_250).await
}

#[tokio::test]
async fn acl_snapshot_released_only_after_final_outcome() -> Result<()> {
    let mut state = RemoteSessionState::default();
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: 1,
        files: vec![NdxEntry {
            ndx: 0,
            entry: acl_budget_entry(),
        }],
        subdirs: vec![],
    };
    state.ingest_page(&page).unwrap();
    state.ledger.record_request(0);
    let (_sender, receiver) = create_in_process_pair();
    let progress = ReceiverProgress::new();
    state
        .handle_file_outcome(&receiver, &progress, 0, FileOutcome::HashMismatch)
        .await?;
    assert!(state.indexed_entry(0).is_some());
    state
        .handle_file_outcome(&receiver, &progress, 0, FileOutcome::Success)
        .await?;
    assert!(state.indexed_entry(0).is_none());
    assert_eq!(state.indexed_len(), 1);
    Ok(())
}

fn acl_budget_entry() -> ObservedItem {
    let entry = nas_entry("a", "a".into(), false);
    let metadata = MetadataObservationParts {
        acl: MetadataObservation::Value {
            value: AclMetadata::new_posix(Some(vec![0; 512 * 1024]), Some(vec![0; 512 * 1024])).unwrap(),
            provenance: MetadataProvenance::Inline,
        },
        ..Default::default()
    }
    .build()
    .unwrap();
    Arc::new((*entry).clone().with_metadata(metadata)).into()
}

#[test]
fn acl_budget_covers_access_and_default_across_pages() {
    let mut state = RemoteSessionState::default();
    let entry = acl_budget_entry();
    let page = |ndx| DirPageResult {
        dir_path: String::new(),
        ndx_start: ndx,
        gap_ndx: ndx + 1,
        files: vec![NdxEntry {
            ndx,
            entry: entry.clone(),
        }],
        subdirs: vec![],
    };
    for index in 0..48 {
        state.ingest_page(&page(index * 2)).unwrap();
    }
    assert!(matches!(
        state.ingest_page(&page(96)),
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert_eq!(state.indexed_len(), 48);
    state.ledger.record_request(0);
    state.record_terminal(0);
    assert!(matches!(
        state.ingest_page(&page(0)),
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    state.ingest_page(&page(96)).unwrap();
    assert_eq!(state.indexed_len(), 49);
}

#[tokio::test]
async fn classified_skips_do_not_accumulate_acl_budget() -> Result<()> {
    let mut state = RemoteSessionState::default();
    let entry = acl_budget_entry();
    let dest = tempdir().unwrap();
    let storage = create_storage(dest.path().to_str().unwrap(), None, true).await?;
    let (sender, receiver) = create_in_process_pair();
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        Arc::new(storage),
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    for index in 0..50 {
        let ndx = index * 2;
        let page = DirPageResult {
            dir_path: String::new(),
            ndx_start: ndx,
            gap_ndx: ndx + 1,
            files: vec![NdxEntry {
                ndx,
                entry: entry.clone(),
            }],
            subdirs: vec![],
        };
        state.ingest_page(&page)?;
        let mut dest_index = DestIndex::new();
        dest_index.insert(entry.entry.clone());
        session
            .classify_page(
                &receiver,
                &mut state,
                &page,
                &mut dest_index,
                false,
                &mpsc::channel(1).0,
                &mut ReceiverEvents {
                    acknowledgements: mpsc::unbounded_channel().1,
                    progress: mpsc::channel(1).1,
                },
            )
            .await?;
        assert!(
            matches!(sender.recv().await, Some(ReceiverMsg::ClassifiedObservation { ndx: id, decision: TransferDecision::Skip }) if id == ndx)
        );
    }
    assert_eq!(state.indexed_len(), 50);
    assert_eq!(state.counts(), (0, 0));
    Ok(())
}

pub(super) fn oversized_history_entry() -> ObservedEntry {
    // 超长的未分段历史是模型层拒绝编码的输入，在账本边界模拟无效观察。
    let backend = BackendIdentity::new(BackendKind::S3, "s3://host/bucket").unwrap();
    let identity = SourceIdentity::new(backend, IdentityStrength::VersionScoped, "v1").unwrap();
    let record = VersionRecord::from_listing(
        "v1",
        true,
        RecordKind::Object {
            size: 1,
            etag: "e".into(),
            modified: None,
        },
        identity.clone(),
    )
    .unwrap();
    let history = ObjectHistory::whole(vec![record; MAX_HISTORY_RECORDS + 1], HistoryOrder::Server).unwrap();
    ObservedEntry::new(
        StoragePath::new("file").unwrap(),
        EntryKind::File,
        Some(1),
        None,
        identity,
    )
    .unwrap()
    .with_history(Some(Box::new(history)))
    .unwrap()
}

#[test]
fn pending_link_preserves_snapshot_model_failure() {
    let entry = oversized_history_entry();
    let mut ledger = TransferLedger::default();
    assert!(matches!(
        ledger.request_link(0, TransferDecision::Skip, &Arc::new(entry)),
        Err(AppError::StorageError(StorageError::ModelValue(_)))
    ));
    assert_eq!(ledger.counts(), (0, 0));
}

#[tokio::test]
async fn early_disk_failure_drains_credit_until_eof_or_source_failure_and_accepts_next_file() {
    for (delta, source_failed) in [(true, false), (false, false), (true, true), (false, true)] {
        let root = tempdir().unwrap();
        fs::write(root.path().join("blocked"), b"old").unwrap();
        let dest = Arc::new(create_storage(root.path().to_str().unwrap(), None, true).await.unwrap());
        let (tx, rx) = mpsc::channel(8);
        let transport = Arc::new(RecordingReceiverTransport {
            incoming: TokioMutex::new(rx),
            sent: TokioMutex::new(Vec::new()),
            fail_credit: false,
            closed: AtomicBool::new(false),
        });
        let receiver = transport.clone();
        let session = RemoteReceiverSession::new(
            Duration::from_secs(5),
            dest,
            SessionConfig {
                transfer_mode: TransferMode::Checkpoint,
                ..session_config()
            },
            FeatureFlags::current(),
            u64::MAX,
            Arc::new(ReceiverProgress::new()),
        );
        let handle = tokio::spawn(async move {
            let mut state = RemoteSessionState::default();
            state.credit = ReceiverCreditState::new(4).unwrap();
            session.run_with_state(&*receiver, mpsc::channel(1).1, &mut state).await
        });
        let src = tempdir().unwrap();
        fs::create_dir(src.path().join("blocked")).unwrap();
        fs::write(src.path().join("blocked/file"), b"abababab").unwrap();
        fs::write(src.path().join("next"), b"").unwrap();
        let storage = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
        let mut files = Vec::new();
        for (ndx, path) in [(0, "blocked/file"), (1, "next")] {
            let entry = observe_path(storage.storage(), Path::new(path)).await.unwrap();
            files.push(NdxEntry {
                ndx,
                entry: Arc::new(entry).into(),
            });
        }
        tx.send(SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files,
            subdirs: vec![],
            gap_ndx: 2,
        }))
        .await
        .unwrap();
        tx.send(SenderMsg::FileListDone { pages: 1, entries: 2 }).await.unwrap();
        tx.send(if delta {
            SenderMsg::DeltaMatch { ndx: 0, block_index: 0 }
        } else {
            SenderMsg::FileBegin { ndx: 0 }
        })
        .await
        .unwrap();
        for expected in 0..=4 {
            // 排空时暂停 Tokio 时钟，独立用真实时间限制等待，避免磁盘调度影响帧间隔。
            let start = Instant::now();
            loop {
                assert!(
                    start.elapsed() < Duration::from_secs(5),
                    "stalled delta={delta} grants={expected}"
                );
                let sent = transport.sent.lock().await;
                if sent.iter().any(|m| matches!(m, ReceiverMsg::Error { ndx: 0, .. }))
                    && sent
                        .iter()
                        .filter(|m| matches!(m, ReceiverMsg::CreditGrant { bytes: 2, .. }))
                        .count()
                        == expected
                {
                    break;
                }
                assert!(!handle.is_finished(), "{sent:?}");
                drop(sent);
                task::yield_now().await;
            }
            if expected == 0 {
                pause();
            }
            if expected < 4 {
                // 整段排空超过空闲时限，帧间间隔小于时限。差分匹配本身也推进流。
                advance(Duration::from_secs(2)).await;
                if delta && expected == 1 {
                    for block_index in 1..=3 {
                        tx.send(SenderMsg::DeltaMatch { ndx: 0, block_index }).await.unwrap();
                        // 匹配帧不返还信用，先等接收端取走该帧再推进时间。
                        while tx.capacity() < tx.max_capacity() {
                            assert!(start.elapsed() < Duration::from_secs(5));
                            task::yield_now().await;
                        }
                        advance(Duration::from_secs(2)).await;
                    }
                }
                let data = Bytes::from_static(b"ab");
                tx.send(if delta {
                    SenderMsg::DeltaData { ndx: 0, data }
                } else {
                    SenderMsg::FileData {
                        ndx: 0,
                        chunk: DataChunk {
                            offset: expected as u64 * 2,
                            data,
                        },
                    }
                })
                .await
                .unwrap();
            }
        }
        resume();
        for msg in [
            if source_failed {
                SenderMsg::EntryError {
                    ndx: Some(0),
                    path: "blocked/file".into(),
                    reason: "read failed".into(),
                }
            } else {
                SenderMsg::EndOfFile {
                    ndx: 0,
                    source_hash: None,
                }
            },
            SenderMsg::FileBegin { ndx: 1 },
            SenderMsg::EndOfFile {
                ndx: 1,
                source_hash: None,
            },
            SenderMsg::TransferDone,
        ] {
            tx.send(msg).await.unwrap();
        }
        timeout(Duration::from_secs(6), handle).await.unwrap().unwrap().unwrap();
        assert_eq!(
            transport
                .sent
                .lock()
                .await
                .iter()
                .filter(|message| matches!(message, ReceiverMsg::Error { ndx: 0, .. }))
                .count(),
            1
        );
        assert!(root.path().join("next").exists(), "{:?}", transport.sent.lock().await);
        assert_eq!(fs::read(root.path().join("blocked")).unwrap(), b"old");
    }
}

#[test]
fn inventory_limits_unacknowledged_directories_even_without_acl() -> Result<()> {
    let mut state = RemoteSessionState::default();
    let entry: ObservedItem = nas_entry("dir", "dir".into(), true).into();
    let page = |start, count| DirPageResult {
        dir_path: String::new(),
        ndx_start: start,
        gap_ndx: start + count,
        files: vec![],
        subdirs: (start..start + count)
            .map(|ndx| NdxEntry {
                ndx,
                entry: entry.clone(),
            })
            .collect(),
    };
    state.ingest_page(&page(0, 65_536))?;
    assert!(matches!(
        state.ingest_page(&page(65_537, 1)),
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert!(state.indexed_entry(65_537).is_none());
    state.ndx_table.release(0);
    state.ingest_page(&page(65_537, 1))?;
    assert_eq!(state.indexed_len(), 65_537);
    Ok(())
}

#[test]
fn inventory_counts_directory_paths_toward_pending_bytes() {
    let mut state = RemoteSessionState::default();
    let path = "d/".repeat(1000) + "d";
    let entry: ObservedItem = nas_entry("d", path.into(), true).into();
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: 52_000,
        files: vec![],
        subdirs: (0..52_000)
            .map(|ndx| NdxEntry {
                ndx,
                entry: entry.clone(),
            })
            .collect(),
    };
    assert!(matches!(
        state.ingest_page(&page),
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert_eq!(state.indexed_len(), 0);
}

#[test]
fn settled_inventory_gaps_cannot_complete_outstanding_requests() -> Result<()> {
    let mut ledger = TransferLedger::default();
    ledger.record_request(0);
    ledger.record_request(2);
    assert!(ledger.record_terminal(2));
    assert!(!ledger.observe_transfer_done()?);
    assert!(!ledger.record_terminal(1));
    assert!(!ledger.is_complete());
    assert!(ledger.record_terminal(0));
    assert!(!ledger.record_terminal(2));
    assert_eq!(ledger.counts(), (2, 2));
    Ok(())
}

#[tokio::test]
async fn missing_inventory_or_transfer_terminal_expires_despite_progress_reports() {
    for inventory_done in [false, true] {
        let dest = tempdir().unwrap();
        let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
        let (sender, receiver) = create_in_process_pair();
        let (tx, rx) = mpsc::channel(1);
        let session = RemoteReceiverSession::new(
            Duration::from_millis(100),
            storage,
            session_config(),
            FeatureFlags::current(),
            u64::MAX,
            Arc::new(ReceiverProgress::new()),
        );
        if inventory_done {
            sender
                .send(SenderMsg::FilePage(DirPageResult {
                    dir_path: String::new(),
                    ndx_start: 0,
                    gap_ndx: 1,
                    files: vec![NdxEntry {
                        ndx: 0,
                        entry: nas_entry("file", "file".into(), false).into(),
                    }],
                    subdirs: vec![],
                }))
                .await
                .unwrap();
            sender
                .send(SenderMsg::EntryError {
                    path: "file".into(),
                    ndx: Some(0),
                    reason: "read failed".into(),
                })
                .await
                .unwrap();
            sender
                .send(SenderMsg::FileListDone { pages: 1, entries: 1 })
                .await
                .unwrap();
        }
        let reports = async {
            while tx.send(progress_snapshot()).await.is_ok() {
                if inventory_done {
                    let _ = sender
                        .send(SenderMsg::EndOfFile {
                            ndx: 0,
                            source_hash: None,
                        })
                        .await;
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        let (result, ()) = tokio::join!(timeout(Duration::from_secs(1), session.run(&receiver, rx)), reports);
        let error = result.expect("live sender stopped advancing the session").unwrap_err();
        let expected = if inventory_done {
            "transfer completion"
        } else {
            "inventory completion"
        };
        assert!(
            matches!(error, AppError::RemoteSessionIdle { phase } if phase == expected),
            "{error:?}"
        );
        while let Some(message) = sender.recv().await {
            assert!(!matches!(message, ReceiverMsg::AllDone));
        }
    }
}

#[test]
fn flat_inventory_admits_more_than_65536_small_files() -> Result<()> {
    let mut state = RemoteSessionState::default();
    let entry: ObservedItem = nas_entry("f", "f".into(), false).into();
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: 65_537,
        files: (0..65_537)
            .map(|ndx| NdxEntry {
                ndx,
                entry: entry.clone(),
            })
            .collect(),
        subdirs: vec![],
    };
    state.ingest_page(&page)?;
    assert!(state.indexed_entry(65_536).is_some());
    Ok(())
}

#[tokio::test]
async fn directory_finalization_reports_progress_without_a_file_ack() {
    let src = tempdir().unwrap();
    fs::create_dir(src.path().join("dir")).unwrap();
    let source = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
    let dir = observe_path(source.storage(), Path::new("dir")).await.unwrap();
    let dest = tempdir().unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let session = RemoteReceiverSession::new(
        Duration::from_secs(3),
        storage,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let (sender, receiver) = create_in_process_pair();
    sender
        .send(SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            gap_ndx: 1,
            files: vec![],
            subdirs: vec![NdxEntry {
                ndx: 0,
                entry: Arc::new(dir).into(),
            }],
        }))
        .await
        .unwrap();
    sender
        .send(SenderMsg::FileListDone { pages: 1, entries: 1 })
        .await
        .unwrap();
    sender.send(SenderMsg::TransferDone).await.unwrap();
    session.run(&receiver, mpsc::channel(1).1).await.unwrap();
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::RequestsDone)));
    let message = timeout(Duration::from_secs(1), sender.recv())
        .await
        .expect("directory progress");
    assert!(
        matches!(message, Some(ReceiverMsg::DirectoriesFinalized { count: 1 })),
        "{message:?}"
    );
}

#[tokio::test]
async fn stalled_progress_send_closes_live_connection() {
    let dest = tempdir().unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = create_in_process_pair_with_capacity(1);
    let (tx, rx) = mpsc::channel(2);
    tx.send(progress_snapshot()).await.unwrap();
    tx.send(progress_snapshot()).await.unwrap();
    let session = RemoteReceiverSession::new(
        Duration::from_millis(100),
        storage,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let error = timeout(Duration::from_secs(1), session.run(&receiver, rx))
        .await
        .expect("progress send hung")
        .unwrap_err();
    assert!(
        matches!(error, AppError::TransportError(TransportError::SendTimeout(_))),
        "{error:?}"
    );
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::Progress(_))));
    assert!(timeout(Duration::from_secs(1), sender.recv()).await.unwrap().is_none());
}

#[cfg(feature = "remote")]
#[tokio::test]
async fn paused_quic_peer_cannot_hold_progress_send_open() {
    use rustls::crypto::ring::default_provider;
    use transport::quic;
    use uuid::Uuid;

    let _ = default_provider().install_default();
    let (endpoint, cert) = quic::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = endpoint.local_addr().unwrap();
    let (pause, paused) = oneshot::channel();
    let (resume, resumed) = std::sync::mpsc::channel();
    // 单独的运行时停在握手之后，连后台多路复用读取也一起暂停。
    let peer = task::spawn_blocking(move || {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let _sender = runtime.block_on(async {
            let sender = quic::connect(address, "localhost", Some(cert.into())).await.unwrap();
            paused.await.unwrap();
            sender
        });
        resumed.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    let receiver = timeout(
        Duration::from_secs(5),
        quic::accept_connection(&endpoint, Duration::from_secs(5)),
    )
    .await
    .unwrap()
    .unwrap();
    pause.send(()).unwrap();
    let dest = tempdir().unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let session = RemoteReceiverSession::new(
        Duration::from_secs(2),
        storage,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let (tx, rx) = mpsc::channel(1);
    let mut snapshot = progress_snapshot();
    // 避免重复字符被帧压缩，持续写满 QUIC 发送窗口。
    snapshot.receiver_id = (0..2048).map(|_| Uuid::new_v4().to_string()).collect();
    let reports = async { while tx.send(snapshot.clone()).await.is_ok() {} };
    let (result, ()) = tokio::join!(timeout(Duration::from_secs(5), session.run(&receiver, rx)), reports);
    resume.send(()).unwrap();
    peer.await.unwrap();
    assert!(
        matches!(
            result,
            Ok(Err(AppError::TransportError(TransportError::SendTimeout(_))))
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn duplicate_eof_before_disk_ack_blocks_cleanup() {
    let entry = nas_entry("empty.txt", PathBuf::from("empty.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();
    state.ledger.record_request(9);
    assert!(state.begin_full(&dc_tx, 9, entry.clone().into()).await.unwrap());
    assert!(state.commit_full(&dc_tx, 9, &entry, &None).await.unwrap());
    assert!(matches!(
        state.commit_delta(&dc_tx, 9, &entry, &None).await,
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    assert!(matches!(dc_rx.try_recv(), Ok(DiskCommitMsg::FileBegin { .. })));
    assert!(matches!(dc_rx.try_recv(), Ok(DiskCommitMsg::FileCommit { .. })));
    assert!(dc_rx.try_recv().is_err());
    let (_peer, receiver) = create_in_process_pair();
    let progress = ReceiverProgress::new();
    state.ledger.observe_transfer_done().unwrap();
    state
        .handle_file_outcome(&receiver, &progress, 9, FileOutcome::Success)
        .await
        .unwrap();
    assert!(!state.ledger.successful());
}

#[tokio::test]
async fn unrequested_marker_is_rejected_before_disk_submission() -> Result<()> {
    let dest = tempdir()?;
    let session = RemoteReceiverSession::new(
        Duration::from_secs(1),
        Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await?),
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let (peer, receiver) = create_in_process_pair();
    let (_progress, rx) = mpsc::channel(1);
    peer.send(SenderMsg::WriteDeleteMarker { ndx: 7 }).await?;
    peer.send(SenderMsg::FileListDone { pages: 0, entries: 0 }).await?;
    peer.send(SenderMsg::TransferDone).await?;
    assert!(matches!(
        session.run(&receiver, rx).await,
        Err(AppError::RemoteAdvertisementProtocol { .. })
    ));
    Ok(())
}

async fn backpressured_session(
    dest: &Path,
) -> Result<(
    RemoteReceiverSession,
    RecordingReceiverTransport,
    mpsc::Sender<SenderMsg>,
)> {
    let session = RemoteReceiverSession::new(
        Duration::from_secs(1),
        Arc::new(create_storage(dest.to_str().unwrap(), None, true).await?),
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let (tx, rx) = mpsc::channel(1);
    let transport = RecordingReceiverTransport {
        incoming: TokioMutex::new(rx),
        sent: TokioMutex::new(Vec::new()),
        fail_credit: false,
        closed: AtomicBool::new(false),
    };
    Ok((session, transport, tx))
}

#[tokio::test]
async fn progress_backpressure_releases_the_writer_for_payload_credit() -> Result<()> {
    let dest = tempdir()?;
    let (session, transport, tx) = backpressured_session(dest.path()).await?;
    let mut state = RemoteSessionState::default();
    state.ledger.record_request(0);
    state.active_transfer = ActiveTransfer::Full { ndx: 0 };
    state.credit = ReceiverCreditState::new(2).unwrap();
    let (dc_tx, mut dc_rx) = mpsc::channel(1);
    tx.send(SenderMsg::FileData {
        ndx: 0,
        chunk: DataChunk {
            offset: 0,
            data: Bytes::from_static(b"abcd"),
        },
    })
    .await
    .unwrap();
    // 共用写锁按 FIFO 唤醒，先阻塞进度，确认已经入盘队列后再放行。
    let blocked = transport.sent.lock().await;
    let resume = async {
        assert!(matches!(
            dc_rx.recv().await,
            Some(DiskCommitMsg::FileChunk { ndx: 0, .. })
        ));
        drop(blocked);
    };
    let send = session.send_with_payload(
        &transport,
        &mut state,
        &dc_tx,
        ReceiverMsg::Progress(progress_snapshot()),
    );
    let (result, ()) = timeout(Duration::from_secs(1), async { tokio::join!(send, resume) })
        .await
        .expect("backpressure persisted after the writer resumed");
    result?;
    assert!(matches!(
        transport.sent.lock().await.as_slice(),
        [ReceiverMsg::Progress(_), ReceiverMsg::CreditGrant { .. }]
    ));
    Ok(())
}

#[tokio::test]
async fn final_redo_source_failure_during_progress_ends_without_another_frame() -> Result<()> {
    let dest = tempdir()?;
    let (session, transport, tx) = backpressured_session(dest.path()).await?;
    let mut state = RemoteSessionState::default();
    state.list_done = true;
    state.ledger.record_request(7);
    assert!(!state.ledger.observe_transfer_done()?);
    assert!(
        !state
            .handle_file_outcome(&transport, &session.progress, 7, FileOutcome::HashMismatch)
            .await?
    );
    let blocked = transport.sent.lock().await;
    assert!(matches!(blocked.as_slice(), [ReceiverMsg::Redo { ndx: 7 }]));
    let (reports, progress_rx) = mpsc::channel(1);
    reports.send(progress_snapshot()).await.unwrap();
    // 先等进度出队，再注入最后一项的失败。确认失败帧已出队才放行进度写入。
    let peer = async {
        let _report = reports.reserve().await.unwrap();
        tx.send(SenderMsg::EntryError {
            ndx: Some(7),
            path: "last".into(),
            reason: "source read failed".into(),
        })
        .await
        .unwrap();
        let _frame = tx.reserve().await.unwrap();
        drop(blocked);
    };
    let run = session.run_with_state(&transport, progress_rx, &mut state);
    let (result, ()) = timeout(Duration::from_secs(3), async { tokio::join!(run, peer) })
        .await
        .expect("receiver hung during final retry");
    result?;
    assert_eq!(state.counts(), (1, 1));
    assert!(state.is_complete());
    assert!(!state.ledger.successful());
    assert_eq!(session.progress.error_count.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn progress_send_renews_idle_only_for_peer_activity() -> Result<()> {
    for peer_activity in [true, false] {
        let dest = tempdir()?;
        let (session, transport, tx) = backpressured_session(dest.path()).await?;
        let mut state = RemoteSessionState::default();
        state.list_done = true;
        state.ledger.record_request(7);
        let blocked = transport.sent.lock().await;
        let (reports, rx) = mpsc::channel(1);
        pause();
        let peer = async {
            sleep(Duration::from_millis(400)).await;
            reports.send(progress_snapshot()).await.unwrap();
            drop(reports.reserve().await.unwrap());
            sleep(Duration::from_millis(200)).await;
            if peer_activity {
                tx.send(SenderMsg::EntryError {
                    ndx: Some(7),
                    path: "last".into(),
                    reason: "read failed".into(),
                })
                .await
                .unwrap();
                drop(tx.reserve().await.unwrap());
            }
            sleep(Duration::from_millis(100)).await;
            drop(blocked);
            // 终态超过初始一秒预算，距真实进展仅 600 ms。
            sleep(Duration::from_millis(500)).await;
            assert_eq!(transport.closed.load(Ordering::SeqCst), !peer_activity);
            tx.send(SenderMsg::TransferDone).await.unwrap();
        };
        let run = session.run_with_state(&transport, rx, &mut state);
        let (result, ()) = tokio::join!(run, peer);
        resume();
        if peer_activity {
            result?;
            assert!(state.is_complete());
        } else {
            assert!(matches!(result, Err(AppError::RemoteSessionIdle { .. })));
        }
    }
    Ok(())
}

#[tokio::test]
async fn listing_failure_waits_for_target_producer_before_returning() -> Result<()> {
    for producer_fails in [false, true] {
        let dest = tempdir()?;
        let (session, transport, tx) = backpressured_session(dest.path()).await?;
        let mut state = RemoteSessionState::default();
        state.ledger.record_request(7);
        let (dc_tx, _rx) = mpsc::channel(1);
        let (items_tx, items_rx) = async_channel::bounded(1);
        let cancel = CancellationToken::new();
        let child = cancel.clone();
        let (done, mut finished) = oneshot::channel();
        let producer = tokio::spawn(async move {
            child.cancelled().await;
            task::yield_now().await;
            drop(items_tx);
            let _ = done.send(());
            assert!(!producer_fails, "injected listing producer failure");
        });
        let iterator = WalkDirAsyncIterator::new(items_rx).with_producer(producer, cancel);
        tx.send(SenderMsg::FileListError {
            path: "source".into(),
            reason: "forced source listing error".into(),
        })
        .await
        .unwrap();
        let result = session
            .receive_listing(&transport, &mut state, &dc_tx, &iterator, |_, _| true)
            .await;
        if producer_fails {
            assert!(matches!(result, Err(AppError::CopyPhaseFailures { source, additional })
            if matches!(*source, AppError::RemoteAdvertisementPeerFailed { .. })
            && matches!(additional.as_slice(), [AppError::StorageError(StorageError::TaskJoinError(_))])));
        } else {
            assert!(matches!(result, Err(AppError::RemoteAdvertisementPeerFailed { .. })));
        }
        assert!(finished.try_recv().is_ok(), "目标枚举生产任务尚未退出");
    }
    Ok(())
}

#[tokio::test]
async fn slow_mirror_listing_allows_requested_payload_and_credit() -> Result<()> {
    credit_during_classification(true).await
}

#[tokio::test]
async fn metadata_verification_allows_requested_payload_and_credit() -> Result<()> {
    credit_during_classification(false).await
}

async fn credit_during_classification(mirror: bool) -> Result<()> {
    let src = tempdir()?;
    let dest = tempdir()?;
    fs::write(src.path().join("file"), b"abcd")?;
    if mirror {
        fs::create_dir_all(dest.path().join("old/sub"))?;
    } else {
        // 大小与 mtime 相同，只有权限不同，强制走属性更新和回读。
        for (root, mode) in [(src.path(), 0o640), (dest.path(), 0o644)] {
            let path = root.join("metadata");
            fs::write(&path, b"x")?;
            fs::set_permissions(&path, Permissions::from_mode(mode))?;
            File::open(&path)?.set_modified(UNIX_EPOCH + Duration::from_secs(1_700_000_000))?;
        }
    }
    let source = create_storage(src.path().to_str().unwrap(), None, false).await?;
    let entry = Arc::new(observe_path(source.storage(), Path::new("file")).await?);
    let (mut session, transport, tx) = backpressured_session(dest.path()).await?;
    session.session_config.delete_target = mirror;
    let gate = gate_namespace(Arc::get_mut(&mut session.dest_storage).unwrap());
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(4).unwrap();
    let (_reports, rx) = mpsc::channel(1);
    let mut files = vec![NdxEntry {
        ndx: 0,
        entry: entry.into(),
    }];
    if !mirror {
        files.push(NdxEntry {
            ndx: 1,
            entry: Arc::new(observe_path(source.storage(), Path::new("metadata")).await?).into(),
        });
    }
    tx.send(SenderMsg::FilePage(DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: files.len() as i32,
        files,
        subdirs: vec![],
    }))
    .await
    .unwrap();
    let peer = async {
        gate.entered.notified().await;
        tx.send(SenderMsg::FileBegin { ndx: 0 }).await.unwrap();
        tx.send(SenderMsg::FileData {
            ndx: 0,
            chunk: DataChunk {
                offset: 0,
                data: Bytes::from_static(b"abcd"),
            },
        })
        .await
        .unwrap();
        while !transport
            .sent
            .lock()
            .await
            .iter()
            .any(|msg| matches!(msg, ReceiverMsg::CreditGrant { .. }))
        {
            task::yield_now().await;
        }
        gate.release.notify_one();
        tx.send(SenderMsg::FileListError {
            path: "source".into(),
            reason: "incomplete inventory".into(),
        })
        .await
        .unwrap();
    };
    let run = session.run_with_state(&transport, rx, &mut state);
    let (result, ()) = timeout(Duration::from_secs(2), async { tokio::join!(run, peer) })
        .await
        .expect("分类期间未返还在途文件的信用");
    assert!(matches!(result, Err(AppError::RemoteAdvertisementPeerFailed { .. })));
    if mirror {
        assert!(dest.path().join("old/sub").is_dir());
    } else {
        assert_eq!(fs::metadata(dest.path().join("metadata"))?.mode() & 0o777, 0o640);
    }
    Ok(())
}

#[tokio::test]
async fn buffered_page_renews_idle_before_progress_send_completes() -> Result<()> {
    let dest = tempdir()?;
    let (session, transport, tx) = backpressured_session(dest.path()).await?;
    let mut state = RemoteSessionState::default();
    state.ledger.record_request(7);
    let (dc_tx, _rx) = mpsc::channel(1);
    let blocked = transport.sent.lock().await;
    pause();
    let start = Deadline::now();
    state.last_activity = Some(start);
    sleep(Duration::from_millis(400)).await;
    let peer = async {
        sleep(Duration::from_millis(400)).await;
        tx.send(SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![],
            subdirs: vec![],
            gap_ndx: 0,
        }))
        .await
        .unwrap();
        drop(tx.reserve().await.unwrap());
        sleep(Duration::from_millis(300)).await;
        drop(blocked);
    };
    let send = session.send_with_payload(
        &transport,
        &mut state,
        &dc_tx,
        ReceiverMsg::Progress(progress_snapshot()),
    );
    let (result, ()) = tokio::join!(send, peer);
    result?;
    let activity = state.last_activity.unwrap();
    assert!(activity >= start + Duration::from_millis(800));
    assert!(activity < start + Duration::from_secs(1));
    assert!(matches!(
        state.next_frame(&transport).await?,
        Some(SenderMsg::FilePage(_))
    ));
    Ok(())
}

#[tokio::test]
async fn remote_skip_reports_once_per_entry_without_creating_target_or_requesting_payload()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let (session, _, _) = backpressured_session(root.path()).await?;
    let history = content_history();
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        files: ObservedItem::all(&history)
            .enumerate()
            .map(|(ndx, entry)| NdxEntry { ndx: ndx as i32, entry })
            .collect(),
        subdirs: Vec::new(),
        gap_ndx: 20,
    };
    let (source_transport, receiver_transport) = create_in_process_pair();
    let classify = || async {
        let mut state = RemoteSessionState::default();
        state.ingest_page(&page)?;
        session
            .classify_page(
                &receiver_transport,
                &mut state,
                &page,
                &mut DestIndex::new(),
                false,
                &mpsc::channel(1).0,
                &mut ReceiverEvents {
                    acknowledgements: mpsc::unbounded_channel().1,
                    progress: mpsc::channel(1).1,
                },
            )
            .await
    };
    classify().await?;
    assert!(
        matches!(source_transport.recv().await, Some(ReceiverMsg::CopySkipped { ndx: 0, reason }) if !reason.is_empty())
    );
    // 其余编号只确认可以释放，不请求载荷，也不再上报业务跳过。
    for expected in 1..20 {
        assert!(
            matches!(timeout(Duration::from_secs(1), source_transport.recv()).await?,
            Some(ReceiverMsg::ClassifiedObservation { ndx, decision: TransferDecision::Skip }) if ndx == expected)
        );
    }
    assert!(
        timeout(Duration::from_millis(20), source_transport.recv())
            .await
            .is_err()
    );
    assert_eq!(std::fs::read_dir(root.path())?.count(), 0);
    drop(source_transport);
    assert!(classify().await.is_err());
    Ok(())
}

#[tokio::test]
async fn directory_finalization_after_disconnect_preserves_existing_permissions() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("dir");
    fs::create_dir(&path)?;
    fs::set_permissions(&path, Permissions::from_mode(0o755))?;
    let dest = create_storage(root.path().to_str().unwrap(), None, true).await?;
    let dir = observe_path(dest.storage(), Path::new("dir")).await?;
    fs::set_permissions(&path, Permissions::from_mode(0o700))?;
    let mut state = RemoteSessionState::default();
    state.ingest_page(&DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: 1,
        files: vec![],
        subdirs: vec![NdxEntry {
            ndx: 0,
            entry: Arc::new(dir).into(),
        }],
    })?;
    state.created_dirs.push(0);
    let (sender, receiver) = create_in_process_pair();
    sender.close().await?;
    let result = state
        .finalize_directories(&receiver, &dest, Duration::from_secs(3))
        .await;
    assert_eq!(fs::metadata(path)?.mode() & 0o777, 0o700);
    assert!(matches!(
        result,
        Err(AppError::TransportError(TransportError::ChannelClosed))
    ));
    Ok(())
}

#[tokio::test]
async fn directory_metadata_failure_revokes_mirror_cleanup() -> Result<()> {
    let root = tempdir()?;
    fs::create_dir(root.path().join("dir"))?;
    let dest = create_storage(root.path().to_str().unwrap(), None, true).await?;
    let dir = observe_path(dest.storage(), Path::new("dir")).await?;
    fs::remove_dir(root.path().join("dir"))?;
    let mut state = RemoteSessionState::default();
    state.ingest_page(&DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        gap_ndx: 1,
        files: vec![],
        subdirs: vec![NdxEntry {
            ndx: 0,
            entry: Arc::new(dir).into(),
        }],
    })?;
    state.created_dirs.push(0);
    state.ledger.observe_transfer_done()?;
    assert!(state.ledger.successful());
    let (sender, receiver) = create_in_process_pair();
    state
        .finalize_directories(&receiver, &dest, Duration::from_secs(3))
        .await?;
    assert!(!state.ledger.successful());
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::EntryError { .. })));
    Ok(())
}

#[tokio::test]
async fn empty_directory_completions_advance_mirror_listing_progress() -> Result<()> {
    let dest = tempdir()?;
    let (mut session, transport, _tx) = backpressured_session(dest.path()).await?;
    session.session_config.delete_target = true;
    let mut state = RemoteSessionState::default();
    let (dc, _rx) = mpsc::channel(1);
    for step in 1..=2 {
        let (tx, rx) = async_channel::bounded(1);
        drop(tx);
        let iterator = WalkDirAsyncIterator::new(rx);
        state.listing.next = Some(Deadline::now());
        session
            .receive_listing(&transport, &mut state, &dc, &iterator, |_, _| unreachable!())
            .await?;
        assert!(
            matches!(transport.sent.lock().await.last(),Some(ReceiverMsg::ListingProgress {steps}) if *steps==step)
        );
    }
    Ok(())
}

#[tokio::test]
async fn backpressured_request_survives_long_active_payload_then_expires_when_idle() -> Result<()> {
    let dest = tempdir()?;
    let (session, transport, tx) = backpressured_session(dest.path()).await?;
    let mut state = RemoteSessionState::default();
    state.ledger.record_request(0);
    state.active_transfer = ActiveTransfer::Full { ndx: 0 };
    let (dc_tx, mut dc_rx) = mpsc::channel(1);
    let control = SessionReceiver {
        inner: &transport,
        budget: Duration::from_secs(1),
        payload_progress: state.payload_progress.clone(),
    };
    let blocked = transport.sent.lock().await;
    pause();
    let peer = async {
        for offset in 0..6 {
            sleep(Duration::from_millis(400)).await;
            tx.send(SenderMsg::FileData {
                ndx: 0,
                chunk: DataChunk {
                    offset,
                    data: Bytes::from_static(b"x"),
                },
            })
            .await
            .unwrap();
            assert!(matches!(
                dc_rx.recv().await,
                Some(DiskCommitMsg::FileChunk { ndx: 0, .. })
            ));
        }
        drop(blocked);
    };
    let send = session.send_with_payload(&control, &mut state, &dc_tx, ReceiverMsg::RequestsDone);
    let (result, ()) = timeout(Duration::from_secs(4), async { tokio::join!(send, peer) })
        .await
        .unwrap();
    result?;
    let sent = transport.sent.lock().await;
    assert!(matches!(sent.as_slice(), [ReceiverMsg::RequestsDone]));
    assert!(matches!(
        control.send(ReceiverMsg::AllDone).await,
        Err(TransportError::SendTimeout(_))
    ));
    Ok(())
}

#[tokio::test]
async fn listing_flushes_pending_observation_before_next_item_without_heartbeats() -> Result<()> {
    let dest = tempdir()?;
    let (mut session, transport, _tx) = backpressured_session(dest.path()).await?;
    session.operation_timeout = Duration::from_millis(600);
    let mut state = RemoteSessionState::default();
    let (dc, _rx) = mpsc::channel(1);
    let (tx, rx) = async_channel::bounded(1);
    let iterator = WalkDirAsyncIterator::new(rx);
    pause();
    let produce = async {
        sleep(Duration::from_millis(150)).await;
        tx.send(StorageEntryMessage::Scanned(nas_entry("a", "a".into(), false)))
            .await
            .unwrap();
        sleep(Duration::from_millis(500)).await;
        assert!(matches!(
            transport.sent.lock().await.as_slice(),
            [ReceiverMsg::ListingProgress { steps: 1 }]
        ));
        drop(tx);
    };
    let enumerate = session.receive_listing(&transport, &mut state, &dc, &iterator, |_, _| true);
    let (result, ()) = tokio::join!(enumerate, produce);
    result
}

#[test]
fn direct_signature_budget_supports_large_sparse_updates_and_limits_disproportionate_targets() {
    let large = 20_u64 << 30;
    assert!(super::basis_limits(large, u64::MAX).1 > large);
    assert!(super::basis_limits(large - 1, u64::MAX).1 >= large);
    assert!(super::basis_limits(large + 1, u64::MAX).1 >= large);
    assert!(super::basis_limits(1024, u64::MAX).1 < large);
    assert_eq!(super::basis_limits(large, 512 << 20).1, 512 << 20);
}

#[tokio::test]
async fn empty_payload_does_not_renew_a_blocked_request() -> Result<()> {
    let dest = tempdir()?;
    let (session, transport, tx) = backpressured_session(dest.path()).await?;
    let mut state = RemoteSessionState::default();
    state.ledger.record_request(0);
    state.active_transfer = ActiveTransfer::Full { ndx: 0 };
    let (dc_tx, mut dc_rx) = mpsc::channel(2);
    let control = SessionReceiver {
        inner: &transport,
        budget: Duration::from_secs(1),
        payload_progress: state.payload_progress.clone(),
    };
    let _blocked = transport.sent.lock().await;
    pause();
    let peer = async {
        sleep(Duration::from_millis(700)).await;
        tx.send(SenderMsg::FileData {
            ndx: 0,
            chunk: DataChunk {
                offset: 0,
                data: Bytes::new(),
            },
        })
        .await
        .unwrap();
        tx.send(SenderMsg::DeltaData {
            ndx: 0,
            data: Bytes::new(),
        })
        .await
        .unwrap();
    };
    let send = session.send_with_payload(&control, &mut state, &dc_tx, ReceiverMsg::RequestsDone);
    let (result, ()) = timeout(Duration::from_millis(1200), async { tokio::join!(send, peer) })
        .await
        .unwrap();
    assert!(result.is_err());
    assert!(transport.closed.load(Ordering::Relaxed));
    assert!(dc_rx.try_recv().is_err());
    Ok(())
}
