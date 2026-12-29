//! One protocol-neutral single-file transfer used by the physical lab matrix.
//!
//! The shell runner supplies an explicitly selected backend profile and an isolated root for
//! each side.  This executable deliberately does not call the legacy URL-dispatching CLI.

use std::collections::HashMap;
use std::env;
use std::error::Error as StdError;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use app::error::StorageError;
use app::migration::local_transfer::{LocalTransferConfig, LocalTransferSink, run_local_transfer};
use async_trait::async_trait;
use data_mover::model::{EntryKind, EntryOperationFailure, FailureClass, ModelValueError, ObservedEntry, StoragePath};
use data_mover::storage::{
    BackendConfig, BackendConnectError, HdfsBackendConfig, LocalBackendConfig, NfsBackendConfig, S3BackendConfig,
    StorageRoleFailure, connect_backend,
};
use data_mover::storage::{
    DeleteTreeItem, DeleteTreeOutcome, DeleteTreeRequest, DeleteTreeTerminalFailure, HdfsConfig, delete_tree,
};
use data_mover::transfer::{TransferFailure, TransferOutcome, TransferPolicy, TransferSide, TransferValueError};
use data_mover::traversal::{TraversalCompletion, TraversalItem, TraversalOutcome, TraversalSession};
use thiserror::Error;
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;

#[path = "single_process_matrix/cifs.rs"]
mod cifs;
#[path = "single_process_matrix/diagnostic.rs"]
mod diagnostic;

const PAYLOAD: &str = "payload.bin";

#[derive(Debug, Error)]
enum MatrixError {
    #[error("matrix environment variable {name} must not be blank")]
    MissingConfiguration { name: &'static str },
    #[error("HDFS cleanup scope and identity registration have not been certified; refusing guarded operation")]
    NamespaceGuardUnavailable,
    #[error("matrix endpoint role must be source or destination")]
    UnknownEndpointRole,
    #[error("matrix profile is not one of the supported lab profiles")]
    UnknownProfile,
    #[error(
        "usage: single_process_matrix SOURCE_PROFILE SOURCE_ROLE SOURCE_ROOT DESTINATION_PROFILE DESTINATION_ROLE DESTINATION_ROOT JOB_ID, --delete-hdfs-run or --delete-verified-hdfs-run with HDFS_BASE RUN_ID, or a CIFS run command with RUN_ID ROLE"
    )]
    Usage,
    #[error("NFSv4.0 matrix cleanup incomplete")]
    NfsCleanup,
    #[error(transparent)]
    DeleteTree(#[from] DeleteTreeTerminalFailure),
    #[error("matrix transfer did not complete exactly one file without failures")]
    TransferFailed,
    #[error("matrix transfer cancelled")]
    Cancelled,
    #[error(transparent)]
    Cifs(#[from] cifs::CifsFailure),
    #[error("non-zero matrix transfer limit is required")]
    InvalidLimit,
    #[error(transparent)]
    Environment(#[from] env::VarError),
    #[error(transparent)]
    Model(#[from] ModelValueError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    BackendConnect(#[from] BackendConnectError),
    #[error(transparent)]
    TransferValue(#[from] TransferValueError),
    #[error(transparent)]
    Application(#[from] app::error::AppError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Role(#[from] StorageRoleFailure),
    #[error(transparent)]
    Capability(#[from] data_mover::storage::CapabilityUnavailable),
}

struct Sink {
    failures: usize,
    source_role: String,
    destination_role: String,
    source_server: Option<&'static str>,
    destination_server: Option<&'static str>,
}

#[async_trait]
impl LocalTransferSink for Sink {
    async fn completed(&mut self, _entry: ObservedEntry, outcome: TransferOutcome) -> app::error::Result<()> {
        println!(
            "{}",
            serde_json::json!({
                "route": format!("{:?}", outcome.route),
                "transferred_bytes": outcome.transferred_bytes,
                "reused_bytes": outcome.reused_bytes,
                "blake3": outcome.blake3.map(|digest| blake3::Hash::from_bytes(digest).to_hex().to_string()),
                "recovery": format!("{:?}", outcome.recovery),
            })
        );
        Ok(())
    }

    async fn entry_failed(&mut self, failure: data_mover::model::EntryOperationFailure) -> app::error::Result<()> {
        diagnostic::emit(
            "observe_source",
            &self.source_role,
            self.source_server,
            diagnostic::Cause::entry(&failure),
            false,
        );
        self.failures += 1;
        Ok(())
    }

    async fn transfer_failed(&mut self, _entry: ObservedEntry, failure: TransferFailure) -> app::error::Result<()> {
        let (role, server) = match failure.side() {
            TransferSide::Source => (self.source_role.as_str(), self.source_server),
            TransferSide::Destination => (self.destination_role.as_str(), self.destination_server),
            TransferSide::Orchestration => ("orchestration", None),
        };
        let cause = failure
            .source()
            .and_then(|error| error.downcast_ref::<StorageRoleFailure>())
            .map_or_else(diagnostic::Cause::unclassified, diagnostic::Cause::role);
        let outcome = if failure.published_data().is_some() {
            "published"
        } else if failure.final_destination_changed() {
            "changed_or_unknown"
        } else {
            "not_indicated"
        };
        diagnostic::record(&format!("{:?}", failure.phase()), role, server, cause, outcome);
        if let Some(error) = failure.cleanup_failure() {
            diagnostic::emit(
                "cleanup_stage",
                &self.destination_role,
                self.destination_server,
                diagnostic::Cause::role(error),
                true,
            );
        }
        self.failures += 1;
        Ok(())
    }
}

fn required(name: &'static str) -> Result<String, MatrixError> {
    let value = env::var(name)?;
    if value.trim().is_empty() {
        return Err(MatrixError::MissingConfiguration { name });
    }
    Ok(value)
}

fn role_host(role: &str) -> Result<String, MatrixError> {
    match role {
        "source" => required("LAB_SOURCE_DATA"),
        "destination" => required("LAB_DEST_DATA"),
        _ => Err(MatrixError::UnknownEndpointRole),
    }
}

fn hdfs_client(role: &str, require_guard: bool) -> Result<HdfsConfig, MatrixError> {
    if require_guard
        || env::var_os("LAB_HDFS_NAMESPACE_ANCHOR").is_some()
        || env::var_os("LAB_HDFS_BLOCK_POOL_ID").is_some()
    {
        // 旧的 Block Pool ID 登记及尚未验收的新跨网关登记均不能降级为普通删除。
        return Err(MatrixError::NamespaceGuardUnavailable);
    }
    let config_dir = env::var("LAB_HDFS_CONFIG_DIR")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    let keytab = required("LAB_HDFS_KEYTAB").map(PathBuf::from)?;
    let principal = required("LAB_HDFS_ADMIN_USER")?;
    let cache = required(match role {
        "source" => "LAB_HDFS_SOURCE_CCACHE",
        "destination" => "LAB_HDFS_DESTINATION_CCACHE",
        _ => return Err(MatrixError::UnknownEndpointRole),
    })?;
    let expected_namenode_principals = env::var_os("LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS")
        .map(|_| required("LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS"))
        .transpose()?
        .map(|principals| principals.split(',').map(str::to_owned).collect());
    Ok(HdfsConfig {
        config_dir,
        overrides: HashMap::new(),
        expected_namenode_principals,
        kerberos_credentials: Some(data_mover::storage::HdfsKerberosCredentials {
            principal: Some(principal),
            keytab: Some(keytab),
            cache: Some(cache),
        }),
    })
}

async fn connect(
    profile: &str, role: &str, root: &str, cancel: &CancellationToken,
) -> Result<data_mover::storage::Storage, MatrixError> {
    if cancel.is_cancelled() {
        return Err(MatrixError::Cancelled);
    }
    let config = match profile {
        "local" => BackendConfig::Local(LocalBackendConfig {
            rename_context: None,
            read_chunk_bytes: None,
            write_chunk_bytes: None,
            root: PathBuf::from(root),
            read_concurrency: NonZeroUsize::new(2).ok_or(MatrixError::InvalidLimit)?,
            write_concurrency: NonZeroUsize::new(2).ok_or(MatrixError::InvalidLimit)?,
        }),
        "nfs3" | "nfs40" | "nfs41" => BackendConfig::Nfs(NfsBackendConfig {
            url: root.to_owned(),
            block_size: None,
            ensure_dir: true,
            transfer_concurrency: None,
        }),
        "cifs_fas2750" => return Ok(cifs::connect_cell(role, root, cancel).await?),
        "s3_standard" => BackendConfig::S3(S3BackendConfig {
            url: format!(
                "s3://{}:{}@{}.{}:9000/{root}",
                required("LAB_S3_ACCESS_KEY")?,
                required("LAB_S3_SECRET_KEY")?,
                required("LAB_S3_BUCKET")?,
                role_host(role)?
            ),
            block_size: None,
            single_put_threshold: None,
        }),
        "s3_dxn" => BackendConfig::S3(S3BackendConfig {
            url: format!(
                "s3://{}:{}@{}.{}/{root}?compat=dxn",
                required("LAB_DXN_S3_ACCESS_KEY")?,
                required("LAB_DXN_S3_SECRET_KEY")?,
                required("LAB_DXN_S3_BUCKET")?,
                required("LAB_DXN_S3_ENDPOINT")?.trim_start_matches("http://")
            ),
            block_size: None,
            single_put_threshold: None,
        }),
        "hdfs" => BackendConfig::Hdfs(HdfsBackendConfig {
            location: root.to_owned(),
            client: hdfs_client(role, false)?,
            block_size: None,
            ensure_dir: true,
        }),
        _ => return Err(MatrixError::UnknownProfile),
    };
    connect_backend(config).await.map_err(|error| {
        diagnostic::emit("connect", role, None, diagnostic::Cause::connect(&error, false), false);
        error.into()
    })
}

async fn session(
    source: &data_mover::storage::Storage, cancel: CancellationToken,
) -> Result<TraversalSession, MatrixError> {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(1).ok_or(MatrixError::InvalidLimit)?, cancel);
    let descriptor = source.read_source()?.describe(&StoragePath::new(PAYLOAD)?).await?;
    let observed = ObservedEntry::new(
        descriptor.path,
        descriptor.kind,
        descriptor.size,
        None,
        descriptor.source_identity,
    )?;
    tokio::spawn(async move {
        let _ = producer.send(TraversalItem::Entry(Box::new(observed))).await;
        producer.finish(Ok(TraversalOutcome::Completed(TraversalCompletion::new({
            let mut totals = data_mover::traversal::ScanTotals::default();
            totals.emitted = 1;
            totals
        }))));
    });
    Ok(session)
}

fn hdfs_cleanup_target(
    root: &str, run_id: &str, configured_base: &str, configured_location: &str,
) -> Result<(url::Url, StoragePath), MatrixError> {
    let suffix = run_id
        .strip_prefix("nightly-")
        .or_else(|| run_id.strip_prefix("release-"))
        .ok_or(MatrixError::Usage)?;
    let hash = suffix
        .strip_suffix("-matrix")
        .or_else(|| suffix.strip_suffix("-e2e"))
        .ok_or(MatrixError::Usage)?;
    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return Err(MatrixError::Usage);
    }
    let mut location = url::Url::parse(root).map_err(|_| MatrixError::Usage)?;
    let configured = url::Url::parse(configured_location).map_err(|_| MatrixError::Usage)?;
    if location.scheme() != "hdfs"
        || configured.scheme() != "hdfs"
        || !location
            .host_str()
            .zip(configured.host_str())
            .is_some_and(|(actual, expected)| actual == expected)
        || location.port() != configured.port()
        || location.password().is_some()
        || location.query().is_some()
        || location.fragment().is_some()
        || location.path() != configured_base
    {
        return Err(MatrixError::Usage);
    }
    let base = location.path().trim_matches('/');
    if base.is_empty()
        || base.split('/').any(|part| {
            part.is_empty()
                || part == "."
                || part == ".."
                || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
    {
        return Err(MatrixError::Usage);
    }
    let path = StoragePath::new(format!("{base}/{run_id}"))?;
    location.set_path("/");
    Ok((location, path))
}

#[cfg(test)]
mod cleanup_scope_tests {
    use super::{MatrixError, hdfs_cleanup_target, hdfs_client};

    use data_mover::model::{EntryOperationFailure, FailureClass, Operation, StoragePath, Transience};
    use data_mover::storage::{DeleteTreeCompletion, DeleteTreeOutcome, StorageRoleFailure};

    #[test]
    fn nfs_cleanup_preserves_the_failed_entry() {
        let denied = EntryOperationFailure::new(
            StoragePath::new("child").unwrap(),
            Operation::Namespace,
            FailureClass::PermissionDenied,
            Transience::Permanent,
            "injected NFS child denial",
        )
        .unwrap();
        let outcome = DeleteTreeOutcome::Completed(DeleteTreeCompletion {
            deleted_entries: 1,
            deleted_directories: 0,
            entry_failures: 1,
        });
        assert!(matches!(
            super::check_nfs_cleanup(outcome, Some(denied.clone())),
            Err(MatrixError::Role(StorageRoleFailure::Entry(error))) if error == denied
        ));
        assert!(matches!(
            super::check_nfs_cleanup(outcome, None),
            Err(MatrixError::NfsCleanup)
        ));
        assert!(matches!(
            super::check_nfs_cleanup(DeleteTreeOutcome::Cancelled, None),
            Err(MatrixError::Cancelled)
        ));
    }

    #[test]
    fn verified_cleanup_refuses_an_unsupported_guard_before_connecting() {
        assert!(matches!(
            hdfs_client("destination", true),
            Err(MatrixError::NamespaceGuardUnavailable)
        ));
    }

    #[test]
    fn permits_only_hashed_scopes_under_the_configured_base_and_nameservice() {
        let scope = format!("nightly-{}-matrix", "a".repeat(64));
        let base = "/tmp/deepsync-nightly/ci";
        let location = "hdfs://hdfscluster/";
        let root = "hdfs://hdfscluster/tmp/deepsync-nightly/ci";
        assert!(hdfs_cleanup_target(root, &scope, base, location).is_ok());
        assert!(hdfs_cleanup_target(root, &scope, base, "hdfs://HdfsCluster/").is_err());
        assert!(
            hdfs_cleanup_target(
                "hdfs://HdfsCluster/tmp/deepsync-nightly/ci",
                &scope,
                base,
                "hdfs://HdfsCluster/"
            )
            .is_ok()
        );
        assert!(hdfs_cleanup_target(root, "nightly-important", base, location).is_err());
        assert!(hdfs_cleanup_target(root, &format!("nightly-{}-other", "a".repeat(64)), base, location).is_err());
        assert!(hdfs_cleanup_target("hdfs://hdfscluster/production", &scope, base, location).is_err());
        assert!(hdfs_cleanup_target("hdfs://other/tmp/deepsync-nightly/ci", &scope, base, location).is_err());
        assert!(hdfs_cleanup_target(root, &format!("nightly-{}-matrix", "A".repeat(64)), base, location).is_err());
    }
}

fn nfs40_run_path(run: &str, uid: u32) -> Option<StoragePath> {
    let suffix = run.strip_prefix("nightly-").or_else(|| run.strip_prefix("release-"))?;
    if !(1..=80).contains(&suffix.len())
        || suffix.contains("..")
        || !suffix.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return None;
    }
    StoragePath::new(format!("ci-{uid}/{run}")).ok()
}

fn check_nfs_cleanup(outcome: DeleteTreeOutcome, failure: Option<EntryOperationFailure>) -> Result<(), MatrixError> {
    match outcome {
        DeleteTreeOutcome::Cancelled => Err(MatrixError::Cancelled),
        DeleteTreeOutcome::Completed(done) => match failure {
            Some(error) => Err(StorageRoleFailure::Entry(error).into()),
            None if done.entry_failures == 0 => Ok(()),
            None => Err(MatrixError::NfsCleanup),
        },
    }
}

async fn cleanup_nfs40(mount: &str, run: &str, uid: u32) -> Result<(), MatrixError> {
    let root = nfs40_run_path(run, uid).ok_or(MatrixError::Usage)?;
    let storage = connect_backend(BackendConfig::Nfs(NfsBackendConfig {
        url: mount.to_owned(),
        block_size: None,
        ensure_dir: false,
        transfer_concurrency: None,
    }))
    .await?;
    let namespace = storage.namespace()?;
    match namespace.stat(&root, false).await {
        Err(StorageRoleFailure::Entry(e)) if e.class() == FailureClass::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(entry) if entry.kind == EntryKind::Directory => {}
        Ok(_) => return Err(MatrixError::NfsCleanup),
    }
    let limit = NonZeroUsize::new(4).ok_or(MatrixError::Usage)?;
    let mut session = delete_tree(
        &storage,
        DeleteTreeRequest {
            root: root.clone(),
            delete_root: true,
            max_inflight_operations: limit,
            max_buffered_items: limit,
            cancel: CancellationToken::new(),
        },
    )?;
    let mut first_failure = None;
    while let Some(item) = session.next_item().await {
        if let DeleteTreeItem::EntryFailure(error) = item {
            first_failure.get_or_insert(error);
        }
    }
    check_nfs_cleanup(session.finish().await?, first_failure)?;
    match namespace.stat(&root, false).await {
        Err(StorageRoleFailure::Entry(e)) if e.class() == FailureClass::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err(MatrixError::NfsCleanup),
    }
}

#[test]
fn cleanup_only_accepts_one_confined_nfs40_run() {
    for invalid in [
        "",
        "nightly-",
        "other-1",
        "release-../peer",
        "nightly-a/b",
        "nightly-a..b",
    ] {
        assert!(nfs40_run_path(invalid, 1000).is_none());
    }
    assert_eq!(
        nfs40_run_path("nightly-123-1", 1000).as_ref().map(StoragePath::as_str),
        Some("ci-1000/nightly-123-1")
    );
}

#[tokio::main]
async fn main() -> Result<(), MatrixError> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    if let [command, mount, run, uid] = args.as_slice()
        && command == "--delete-nfs40-run"
    {
        return cleanup_nfs40(mount, run, uid.parse().map_err(|_| MatrixError::Usage)?).await;
    }
    if let [command, run_id, role] = args.as_slice()
        && let Some(action) = cifs::Action::parse(command)
    {
        return Ok(action.run(run_id, role).await?);
    }
    if let [command, root, run_id] = args.as_slice() {
        let verified = command == "--delete-verified-hdfs-run";
        if command == "--delete-hdfs-run" || verified {
            let (location, path) = hdfs_cleanup_target(
                root,
                run_id,
                &required("LAB_HDFS_BASE_PATH")?,
                &required("LAB_HDFS_LOCATION")?,
            )?;
            let storage = match connect_backend(BackendConfig::Hdfs(HdfsBackendConfig {
                location: location.to_string(),
                client: hdfs_client("destination", verified)?,
                block_size: None,
                ensure_dir: false,
            }))
            .await
            {
                Ok(storage) => storage,
                Err(error) => {
                    if let Some(failure) = error.session_failure() {
                        eprintln!("HDFS_CLEANUP_FAILURE={:?}", failure.class());
                    } else {
                        eprintln!("HDFS_CLEANUP_FAILURE=connection_unknown");
                    }
                    return Err(error.into());
                }
            };
            match storage.namespace()?.delete_subtree(&path, false).await {
                Ok(()) => {}
                Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::NotFound => {}
                Err(error) => {
                    let class = match &error {
                        StorageRoleFailure::Entry(failure) => failure.class(),
                        StorageRoleFailure::Session(failure) => failure.class(),
                    };
                    eprintln!("HDFS_CLEANUP_FAILURE={class:?}");
                    return Err(error.into());
                }
            }
            if verified {
                println!("HDFS_CLEANUP_VERIFIED");
            }
            return Ok(());
        }
    }
    if args.len() != 7 {
        return Err(MatrixError::Usage);
    }
    let (source_profile, source_role, source_root, destination_profile, destination_role, destination_root, job) =
        (&args[0], &args[1], &args[2], &args[3], &args[4], &args[5], &args[6]);
    let cancel = CancellationToken::new();
    #[cfg(unix)]
    {
        let mut terminate = signal(SignalKind::terminate())?;
        let cancel = cancel.clone();
        tokio::spawn(async move {
            terminate.recv().await;
            cancel.cancel();
        });
    }
    let source = connect(source_profile, source_role, source_root, &cancel).await?;
    if cancel.is_cancelled() {
        return Err(MatrixError::Cancelled);
    }
    let destination = connect(destination_profile, destination_role, destination_root, &cancel).await?;
    if cancel.is_cancelled() {
        return Err(MatrixError::Cancelled);
    }
    let mut sink = Sink {
        failures: 0,
        source_role: source_role.clone(),
        destination_role: destination_role.clone(),
        source_server: cifs::diagnostic_server(source_profile, source_role),
        destination_server: cifs::diagnostic_server(destination_profile, destination_role),
    };
    let traversal = session(&source, cancel.clone()).await.inspect_err(|error| {
        if let MatrixError::Role(error) = error {
            diagnostic::emit(
                "observe_source",
                source_role,
                sink.source_server,
                diagnostic::Cause::role(error),
                false,
            );
        }
    })?;
    let report = run_local_transfer(
        traversal,
        LocalTransferConfig {
            job_identity: job.to_owned(),
            source,
            destination,

            max_concurrent_files: NonZeroUsize::new(1).ok_or(MatrixError::InvalidLimit)?,

            transfer_policy: TransferPolicy::Checkpointed,
            cancel: cancel.clone(),
        },
        &mut sink,
    )
    .await?;
    if report.cancelled || cancel.is_cancelled() {
        return Err(MatrixError::Cancelled);
    }
    if report.completed_files != 1 || sink.failures != 0 {
        return Err(MatrixError::TransferFailed);
    }
    Ok(())
}
