//! 私有 FAS2750 实验目录的所有权校验和清理策略。

use std::env;
use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use data_mover::model::{EntryKind, EntryOperationFailure, FailureClass, ModelValueError, StoragePath};
use data_mover::storage::{
    BackendConfig, BackendConnectError, CapabilityUnavailable, CifsBackendConfig, CifsGuestPolicy, CifsSigningPolicy,
    CreateDirectoryAllFailure, DeleteTreeItem, DeleteTreeOutcome, DeleteTreeRequest, DeleteTreeTerminalFailure,
    Namespace, Storage, StorageRoleFailure, connect_backend, create_directory_all, delete_tree,
};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::diagnostic::{Cause, emit, record};

const SHARE: &str = "deepsync_nightly";
const USERNAME: &str = r"USMP_TEST\dsnightly";
const FORK_SHARE: &str = "ds_fork_ci";
// Pin the fork account without publishing its login in the test source.
const FORK_USER_DIGEST: &str = "e65149404d9166ad0e2cd68f834d1a7feabe2629b95397afb82cf67e59324901";
const MATRIX_DIR: &str = "single-process-matrix";

#[derive(Debug, Error)]
pub(super) enum CifsError {
    #[error("CIFS matrix requires the dedicated Nightly account and a nonblank password")]
    Credentials,
    #[error("invalid CIFS matrix scope, cell path or endpoint role")]
    InvalidScope,
    #[error("CIFS matrix ownership receipt is missing or invalid")]
    Receipt,
    #[error("CIFS run ownership could not be verified")]
    Ownership,
    #[error("the exclusive CIFS run scope create has an unresolved outcome")]
    ClaimOutcomeUnknown,
    #[error("CIFS run scope still exists after cleanup")]
    ScopeRemaining,
    #[error("CIFS operation cancelled")]
    Cancelled,
    #[error("CIFS deletion returned inconsistent completion evidence")]
    Incomplete,
    #[error("CIFS ownership receipt encoding failed")]
    ReceiptJson(#[from] serde_json::Error),
    #[error("CIFS ownership receipt I/O failed")]
    ReceiptIo(#[from] io::Error),
    #[error(transparent)]
    Path(#[from] ModelValueError),
    #[error(transparent)]
    Connect(#[from] BackendConnectError),
    #[error(transparent)]
    Capability(#[from] CapabilityUnavailable),
    #[error(transparent)]
    Role(#[from] StorageRoleFailure),
    #[error(transparent)]
    CreateCell(#[from] CreateDirectoryAllFailure),
    #[error(transparent)]
    DeleteEntry(#[from] EntryOperationFailure),
    #[error(transparent)]
    DeleteTerminal(#[from] DeleteTreeTerminalFailure),
}

impl CifsError {
    fn cause(&self) -> Cause {
        match self {
            Self::Connect(error) => Cause::connect(error, true),
            Self::Role(error) | Self::CreateCell(CreateDirectoryAllFailure::Role(error)) => Cause::role(error),
            Self::DeleteEntry(error) => Cause::entry(error),
            Self::DeleteTerminal(DeleteTreeTerminalFailure::Session(error)) => Cause::session(error),
            Self::Credentials => Cause::class(FailureClass::Authentication),
            Self::InvalidScope | Self::Path(_) => Cause::class(FailureClass::InvalidInput),
            Self::Ownership | Self::ScopeRemaining => Cause::class(FailureClass::Conflict),
            Self::ClaimOutcomeUnknown => Cause::unknown_outcome(FailureClass::Conflict),
            Self::Cancelled => Cause::class(FailureClass::Cancelled),
            _ => Cause::class(FailureClass::Internal),
        }
    }
}

#[derive(Debug, Error)]
#[error("CIFS matrix {phase} failed")]
pub(super) struct CifsFailure {
    phase: &'static str,
    #[source]
    source: CifsError,
}

impl CifsFailure {
    fn blocks_cleanup(&self) -> bool {
        let class = self.source.cause().failure_class();
        matches!(self.source, CifsError::Ownership)
            || class.is_some_and(is_access_denial)
            || (matches!(self.source, CifsError::Role(_))
                && class == Some(FailureClass::Conflict)
                && matches!(
                    self.phase,
                    "observe_scope" | "observe_marker" | "observe_data" | "confirm_absence"
                ))
    }
}

fn is_access_denial(class: FailureClass) -> bool {
    matches!(class, FailureClass::Authentication | FailureClass::PermissionDenied)
}

fn at<T, E: Into<CifsError>>(phase: &'static str, result: Result<T, E>) -> Result<T, CifsFailure> {
    result.map_err(|error| CifsFailure {
        phase,
        source: error.into(),
    })
}

#[derive(Clone, Copy)]
enum Role {
    Source,
    Destination,
}

impl Role {
    fn parse(value: &str) -> Result<Self, CifsError> {
        match value {
            "source" => Ok(Self::Source),
            "destination" => Ok(Self::Destination),
            _ => Err(CifsError::InvalidScope),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Destination => "destination",
        }
    }

    fn server(self) -> &'static str {
        match self {
            Self::Source => "10.128.61.102",
            Self::Destination => "10.128.61.103",
        }
    }

    fn config(self, root: Option<String>, username: String, password: String) -> Result<CifsBackendConfig, CifsError> {
        let share = selected_share(&username)?;
        if password.trim().is_empty() {
            return Err(CifsError::Credentials);
        }
        Ok(CifsBackendConfig {
            server: self.server().into(),
            share: share.into(),
            root,
            username,
            password,
            ensure_dir: false,
            signing_policy: CifsSigningPolicy::Required,
            guest_policy: CifsGuestPolicy::Deny,
        })
    }

    async fn connect(self, root: Option<String>) -> Result<Storage, CifsError> {
        let username = env::var("LAB_CIFS_NIGHTLY_USERNAME").map_err(|_| CifsError::Credentials)?;
        let password = env::var("LAB_CIFS_NIGHTLY_PASSWORD").map_err(|_| CifsError::Credentials)?;
        Ok(connect_backend(BackendConfig::Cifs(self.config(root, username, password)?)).await?)
    }
}

fn selected_share(username: &str) -> Result<&'static str, CifsError> {
    match env::var("LAB_CIFS_NIGHTLY_SHARE").as_deref() {
        Err(env::VarError::NotPresent) | Ok(SHARE) if username.eq_ignore_ascii_case(USERNAME) => Ok(SHARE),
        Ok(FORK_SHARE)
            if blake3::hash(username.to_ascii_lowercase().as_bytes()).to_hex().as_str() == FORK_USER_DIGEST =>
        {
            Ok(FORK_SHARE)
        }
        _ => Err(CifsError::Credentials),
    }
}

fn selected_share_from_env() -> Result<&'static str, CifsError> {
    let username = env::var("LAB_CIFS_NIGHTLY_USERNAME").map_err(|_| CifsError::Credentials)?;
    selected_share(&username)
}

fn nonce(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn validate_run_id(run_id: &str) -> Result<(), CifsError> {
    let suffix = run_id
        .strip_prefix("nightly-")
        .or_else(|| run_id.strip_prefix("release-"));
    if suffix.is_some_and(|value| {
        (1..=80).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    }) {
        Ok(())
    } else {
        Err(CifsError::InvalidScope)
    }
}

fn cell_path(role: Role, cell: &str) -> Result<StoragePath, CifsError> {
    let (source, destination) = cell.split_once("__").ok_or(CifsError::InvalidScope)?;
    let profile = |name: &str| {
        (1..=40).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && !name.contains("__")
    };
    let endpoint = match role {
        Role::Source => source,
        Role::Destination => destination,
    };
    if endpoint != "cifs_fas2750" || !profile(source) || !profile(destination) {
        return Err(CifsError::InvalidScope);
    }
    Ok(StoragePath::new(format!("{MATRIX_DIR}/{cell}/{}", role.name()))?)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Phase {
    Prepared,
    Creating,
    Created,
    Claimed,
    Ready,
    Finalizing,
    // 两端验证过标记，且清理开始时仍能查到标记。延迟提交只可能出现在该范围内。
    FinalizingReady,
    // 任一端拒绝检查或无法确认所有权后，两端都必须保留现场。
    Blocked,
}

#[derive(Deserialize, Serialize)]
struct OwnedScope {
    run_id: String,
    share: String,
    scope: String,
    token: String,
    phase: Phase,
}

impl OwnedScope {
    fn prepare(run_id: &str, path: &Path, share: &str) -> Result<(), CifsError> {
        validate_run_id(run_id)?;
        Self {
            run_id: run_id.to_owned(),
            share: share.to_owned(),
            scope: format!("ts-matrix-{}", Uuid::new_v4().simple()),
            token: Uuid::new_v4().simple().to_string(),
            phase: Phase::Prepared,
        }
        .persist(path, false)
    }

    fn from_receipt(run_id: &str, path: &Path, share: &str) -> Result<Self, CifsError> {
        validate_run_id(run_id)?;
        let owned: Self = serde_json::from_reader(fs::File::open(path)?)?;
        if owned.run_id != run_id
            || owned.share != share
            || !owned.scope.strip_prefix("ts-matrix-").is_some_and(nonce)
            || !nonce(&owned.token)
        {
            return Err(CifsError::Receipt);
        }
        Ok(owned)
    }

    fn persist(&self, path: &Path, replace: bool) -> Result<(), CifsError> {
        let parent = path.parent().ok_or(CifsError::Receipt)?;
        let mut file = NamedTempFile::new_in(parent)?;
        serde_json::to_writer(file.as_file_mut(), self)?;
        file.as_file().sync_all()?;
        if replace {
            file.persist(path)
        } else {
            file.persist_noclobber(path)
        }
        .map_err(|error| error.error)?;
        fs::File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn advance(&mut self, phase: Phase, path: &Path) -> Result<(), CifsFailure> {
        self.phase = phase;
        at("persist_receipt", self.persist(path, true))
    }

    fn marker_name(&self) -> String {
        format!(".owner-{}", self.token)
    }

    fn paths(&self) -> Result<(StoragePath, StoragePath), CifsFailure> {
        let scope = at("load_receipt", StoragePath::new(&self.scope))?;
        let marker = at(
            "load_receipt",
            StoragePath::new(format!("{scope}/{}", self.marker_name())),
        )?;
        Ok((scope, marker))
    }

    async fn claim(&mut self, namespace: &dyn Namespace, receipt: &Path) -> Result<(), CifsFailure> {
        at(
            "claim_scope",
            (self.phase == Phase::Prepared).then_some(()).ok_or(CifsError::Receipt),
        )?;
        let (scope, marker) = self.paths()?;
        // 请求前持久化意图。只有 CREATE_NEW 的明确成功才能授权创建标记。
        self.advance(Phase::Creating, receipt)?;
        at("create_scope", namespace.create_directory(&scope).await)?;
        record_mutation(Role::Source, "create_scope");
        self.advance(Phase::Created, receipt)?;
        at("create_marker", namespace.create_directory(&marker).await)?;
        record_mutation(Role::Source, "create_marker");
        self.advance(Phase::Claimed, receipt)
    }

    fn check_cleanup_authority(&self) -> Result<(), CifsFailure> {
        if self.phase == Phase::Blocked {
            return at("check_ownership", Err(CifsError::Ownership));
        }
        if self.phase == Phase::Creating {
            // 即使此刻查不到目录，服务端也可能稍后提交未确认的创建。
            return at("check_ownership", Err(CifsError::ClaimOutcomeUnknown));
        }
        Ok(())
    }

    async fn confirm_absence(&self, storage: &Storage) -> Result<(), CifsFailure> {
        self.check_cleanup_authority()?;
        let namespace = at("confirm_absence", storage.namespace())?;
        let (scope, _) = self.paths()?;
        if at("confirm_absence", directory_exists(namespace.as_ref(), &scope).await)? {
            return at("confirm_absence", Err(CifsError::ScopeRemaining));
        }
        Ok(())
    }

    async fn cleanup(&mut self, storage: &Storage, receipt: &Path, role: Role) -> Result<(), CifsFailure> {
        self.check_cleanup_authority()?;
        let result = self.cleanup_owned(storage, receipt, role).await;
        self.finish_cleanup(receipt, role, result)
    }

    fn finish_cleanup(
        &mut self, receipt: &Path, role: Role, result: Result<(), CifsFailure>,
    ) -> Result<(), CifsFailure> {
        // 驱动返回前撤销回执授权，即使监督进程未能保存本次诊断，对端也不能继续删除。
        if let Err(error) = &result
            && error.blocks_cleanup()
            && let Err(persist_error) = self.advance(Phase::Blocked, receipt)
        {
            report_failure(role, &result);
            return Err(persist_error);
        }
        result
    }

    async fn cleanup_owned(&mut self, storage: &Storage, receipt: &Path, role: Role) -> Result<(), CifsFailure> {
        let namespace = at("observe_scope", storage.namespace())?;
        let (scope, marker) = self.paths()?;
        if !at("observe_scope", directory_exists(namespace.as_ref(), &scope).await)? {
            return Ok(());
        }
        // 已存在的目录必须有独占创建的确认记录。未知创建结果不能授权删除。
        at(
            "check_ownership",
            (self.phase != Phase::Prepared)
                .then_some(())
                .ok_or(CifsError::Ownership),
        )?;
        let marker_present = at("observe_marker", directory_exists(namespace.as_ref(), &marker).await)?;
        if !marker_present && !matches!(self.phase, Phase::Created | Phase::Finalizing | Phase::FinalizingReady) {
            return at("check_ownership", Err(CifsError::Ownership));
        }
        let data = at("observe_data", StoragePath::new(format!("{scope}/{MATRIX_DIR}")))?;
        if at("observe_data", directory_exists(namespace.as_ref(), &data).await)? {
            // Ready 已在上面核对标记；FinalizingReady 持久化了该核对结果。
            at(
                "check_ownership",
                matches!(self.phase, Phase::Ready | Phase::FinalizingReady)
                    .then_some(())
                    .ok_or(CifsError::Ownership),
            )?;
            at("delete_data", delete_data(storage, data.clone()).await)?;
            record_mutation(role, "delete_data");
            if at("observe_data", directory_exists(namespace.as_ref(), &data).await)? {
                return at("observe_data", Err(CifsError::ScopeRemaining));
            }
        }
        // 独占范围的根不能由 cell 请求重建。根删除前，延迟的 cell 创建仍可提交，
        // 因此先持久化递归清理授权，再删除标记；非 Ready 的回执只允许删除空目录。
        match self.phase {
            Phase::Finalizing | Phase::FinalizingReady => (),
            Phase::Ready => self.advance(Phase::FinalizingReady, receipt)?,
            _ => self.advance(Phase::Finalizing, receipt)?,
        }
        if marker_present {
            at("delete_marker", namespace.delete(&marker).await)?;
            record_mutation(role, "delete_marker");
        }
        at("delete_scope", namespace.delete(&scope).await)?;
        record_mutation(role, "delete_scope");
        self.confirm_absence(storage).await
    }
}

async fn verify_marker(namespace: &dyn Namespace, marker: &StoragePath) -> Result<(), CifsError> {
    if directory_exists(namespace, marker).await? {
        Ok(())
    } else {
        Err(CifsError::Ownership)
    }
}

async fn directory_exists(namespace: &dyn Namespace, path: &StoragePath) -> Result<bool, CifsError> {
    match namespace.stat(path, true).await {
        Ok(entry) if entry.kind == EntryKind::Directory => Ok(true),
        Ok(_) => Err(CifsError::Ownership),
        Err(StorageRoleFailure::Entry(error)) if error.class() == FailureClass::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

async fn delete_data(storage: &Storage, root: StoragePath) -> Result<(), CifsError> {
    let limit = NonZeroUsize::new(4).ok_or(CifsError::Incomplete)?;
    let mut deletion = delete_tree(
        storage,
        DeleteTreeRequest {
            root,
            delete_root: true,
            max_inflight_operations: limit,
            max_buffered_items: limit,
            cancel: CancellationToken::new(),
        },
    )?;
    let mut failure = None;
    let mut denial = None;
    while let Some(item) = deletion.next_item().await {
        if let DeleteTreeItem::EntryFailure(error) = item {
            if is_access_denial(error.class()) {
                denial.get_or_insert(error);
            } else {
                failure.get_or_insert(error);
            }
        }
    }
    let outcome = deletion.finish().await;
    // 已收到的拒绝证据必须保留到清理收尾，防止对端继续删除。
    if let Some(error) = denial {
        return Err(error.into());
    }
    match outcome? {
        DeleteTreeOutcome::Cancelled => Err(CifsError::Cancelled),
        DeleteTreeOutcome::Completed(result) => match failure {
            Some(error) => Err(error.into()),
            None if result.entry_failures == 0 => Ok(()),
            None => Err(CifsError::Incomplete),
        },
    }
}

fn receipt_path() -> Result<PathBuf, CifsError> {
    env::var_os("TS_SINGLE_CIFS_RECEIPT")
        .map(PathBuf::from)
        .ok_or(CifsError::Receipt)
}

pub(super) fn diagnostic_server(profile: &str, role: &str) -> Option<&'static str> {
    if profile == "cifs_fas2750" {
        Role::parse(role).ok().map(Role::server)
    } else {
        None
    }
}

async fn prepare_cell(
    role: Role, storage: &Storage, marker: &StoragePath, cell: &StoragePath, cancel: &CancellationToken,
) -> Result<(), CifsFailure> {
    let namespace = at("observe_marker", storage.namespace())?;
    tokio::select! {
        biased;
        () = cancel.cancelled() => return at("observe_marker", Err(CifsError::Cancelled)),
        result = verify_marker(namespace.as_ref(), marker) => at("observe_marker", result)?,
    }
    // 取消后不再推进逐级创建。在途请求仍可能提交，由已确认拥有的运行范围负责清理。
    if cancel.is_cancelled() {
        return at("observe_marker", Err(CifsError::Cancelled));
    }
    tokio::select! {
        biased;
        () = cancel.cancelled() => at("create_cell", Err(CifsError::Cancelled)),
        result = create_directory_all(storage, cell) => at("create_cell", result),
    }?;
    record_mutation(role, "create_cell");
    Ok(())
}

pub(super) async fn connect_cell(role: &str, cell: &str, cancel: &CancellationToken) -> Result<Storage, CifsFailure> {
    let role = at("cell_path", Role::parse(role))?;
    let result = async {
        let cell = at("cell_path", cell_path(role, cell))?;
        let receipt = at("load_receipt", receipt_path())?;
        let run_id = at(
            "load_receipt",
            env::var("TS_SINGLE_MATRIX_RUN_ID").map_err(|_| CifsError::Receipt),
        )?;
        let share = match selected_share_from_env() {
            Ok(share) => share,
            Err(error) => return at("load_receipt", Err(error)),
        };
        let owned = at("load_receipt", OwnedScope::from_receipt(&run_id, &receipt, share))?;
        at(
            "check_ownership",
            (owned.phase == Phase::Ready).then_some(()).ok_or(CifsError::Ownership),
        )?;
        let marker = at("load_receipt", StoragePath::new(owned.marker_name()))?;
        let storage = tokio::select! {
            biased;
            () = cancel.cancelled() => return at("connect", Err(CifsError::Cancelled)),
            result = role.connect(Some(owned.scope.clone())) => at("connect", result)?,
        };
        prepare_cell(role, &storage, &marker, &cell, cancel).await?;
        tokio::select! {
            biased;
            () = cancel.cancelled() => at("connect_cell", Err(CifsError::Cancelled)),
            result = role.connect(Some(format!("{}/{cell}", owned.scope))) => at("connect_cell", result),
        }
    }
    .await;
    report_failure(role, &result);
    result
}

fn report_failure<T>(role: Role, result: &Result<T, CifsFailure>) {
    if let Err(error) = result {
        let mutation = matches!(
            error.phase,
            "create_scope" | "create_marker" | "create_cell" | "delete_data" | "delete_marker" | "delete_scope"
        );
        emit(
            error.phase,
            role.name(),
            Some(role.server()),
            error.source.cause(),
            mutation,
        );
    }
}

fn record_mutation(role: Role, phase: &str) {
    record(
        phase,
        role.name(),
        Some(role.server()),
        Cause::acknowledged_namespace(),
        "acknowledged",
    );
}

pub(super) enum Action {
    Prepare,
    Claim,
    Verify,
    Delete,
    Confirm,
}

impl Action {
    pub(super) fn parse(command: &str) -> Option<Self> {
        match command {
            "--prepare-cifs-run" => Some(Self::Prepare),
            "--claim-cifs-run" => Some(Self::Claim),
            "--verify-cifs-run" => Some(Self::Verify),
            "--delete-cifs-run" => Some(Self::Delete),
            "--confirm-cifs-run" => Some(Self::Confirm),
            _ => None,
        }
    }

    pub(super) async fn run(self, run_id: &str, role: &str) -> Result<(), CifsFailure> {
        let role = at("endpoint", Role::parse(role))?;
        let result = async {
            let share = match selected_share_from_env() {
                Ok(share) => share,
                Err(error) => return at("load_receipt", Err(error)),
            };
            let receipt = at("load_receipt", receipt_path())?;
            self.execute(run_id, role, &receipt, share, role.connect(None)).await
        }
        .await;
        report_failure(role, &result);
        result
    }

    async fn execute(
        self, run_id: &str, role: Role, receipt: &Path, share: &str,
        connect: impl Future<Output = Result<Storage, CifsError>>,
    ) -> Result<(), CifsFailure> {
        match (&self, role) {
            (Self::Prepare, Role::Source) => return at("persist_receipt", OwnedScope::prepare(run_id, receipt, share)),
            (Self::Claim, Role::Source) | (Self::Verify, Role::Destination) | (Self::Delete | Self::Confirm, _) => (),
            _ => return at("endpoint", Err(CifsError::InvalidScope)),
        }
        let mut owned = at("load_receipt", OwnedScope::from_receipt(run_id, receipt, share))?;
        let cleanup = matches!(self, Self::Delete | Self::Confirm);
        if cleanup {
            owned.check_cleanup_authority()?;
        }
        let storage = match at("connect", connect.await) {
            Err(error) if cleanup => return owned.finish_cleanup(receipt, role, Err(error)),
            result => result?,
        };
        match self {
            Self::Claim => {
                let namespace = at("claim_scope", storage.namespace())?;
                owned.claim(namespace.as_ref(), receipt).await
            }
            Self::Verify => {
                at(
                    "check_ownership",
                    (owned.phase == Phase::Claimed)
                        .then_some(())
                        .ok_or(CifsError::Ownership),
                )?;
                let (_, marker) = owned.paths()?;
                let namespace = at("observe_marker", storage.namespace())?;
                at("observe_marker", verify_marker(namespace.as_ref(), &marker).await)?;
                owned.advance(Phase::Ready, receipt)
            }
            Self::Delete => owned.cleanup(&storage, receipt, role).await,
            Self::Confirm => {
                let result = owned.confirm_absence(&storage).await;
                owned.finish_cleanup(receipt, role, result)
            }
            Self::Prepare => at("endpoint", Err(CifsError::InvalidScope)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::process::Command;
    use std::sync::Arc;

    use async_trait::async_trait;
    use data_mover::model::{BackendIdentity, BackendKind, BackendSessionFailure, Operation, Transience};
    use data_mover::storage::{
        BackendCapabilities, CapabilityAvailability, ListRequest, ListingStream, LocalBackendConfig, SourceDescriptor,
        StorageBuilder, UnsupportedReason,
    };
    use tempfile::tempdir;

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    const RUN_ID: &str = "nightly-100-1";

    #[test]
    fn only_the_dedicated_identity_and_share_are_configured() -> TestResult {
        for (role, server) in [(Role::Source, "10.128.61.102"), (Role::Destination, "10.128.61.103")] {
            let config = role.config(None, USERNAME.into(), "fixture-password".into())?;
            assert_eq!((config.server.as_str(), config.share.as_str()), (server, SHARE));
            assert!(!config.ensure_dir);
            assert_eq!(config.guest_policy, CifsGuestPolicy::Deny);
            assert_eq!(config.signing_policy, CifsSigningPolicy::Required);
            assert!(matches!(
                role.config(None, r"USMP_TEST\peer".into(), "secret".into()),
                Err(CifsError::Credentials)
            ));
        }
        Ok(())
    }

    #[test]
    fn cell_paths_accept_new_profiles_without_allowing_path_injection() -> TestResult {
        assert_eq!(
            cell_path(Role::Source, "cifs_fas2750__future_backend")?.as_str(),
            "single-process-matrix/cifs_fas2750__future_backend/source",
        );
        assert_eq!(
            cell_path(Role::Destination, "cifs_fas2750__cifs_fas2750")?.as_str(),
            "single-process-matrix/cifs_fas2750__cifs_fas2750/destination",
        );
        for invalid in [
            "",
            "local__cifs_fas2750",
            "cifs_fas2750__../local",
            "cifs_fas2750__local%2foutside",
            "cifs_fas2750__local__local",
        ] {
            assert!(cell_path(Role::Source, invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    async fn local(root: &Path) -> TestResult<Storage> {
        Ok(connect_backend(BackendConfig::Local(LocalBackendConfig {
            rename_context: None,
            read_chunk_bytes: None,
            write_chunk_bytes: None,
            root: root.to_owned(),
            read_concurrency: NonZeroUsize::MIN,
            write_concurrency: NonZeroUsize::MIN,
        }))
        .await?)
    }

    fn failure(path: &StoragePath, class: FailureClass) -> StorageRoleFailure {
        StorageRoleFailure::Entry(
            EntryOperationFailure::new(
                path.clone(),
                Operation::Namespace,
                class,
                Transience::Unknown,
                "injected fixture failure",
            )
            .unwrap(),
        )
    }

    #[derive(Clone)]
    enum Fault {
        CreateScopeAck,
        CreateScopeDelayed,
        CreateMarkerAck,
        DeleteMarkerAck,
        DeleteScopeAck,
        LateCell(PathBuf),
        ObserveMarker(FailureClass),
        DeleteData(Vec<FailureClass>, Option<FailureClass>),
        CancelOnMarker(CancellationToken),
        CancelOnCreate(CancellationToken),
    }

    struct FaultyNamespace {
        inner: Arc<dyn Namespace>,
        fault: Fault,
    }

    fn marker(path: &StoragePath) -> bool {
        path.as_str()
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(".owner-"))
    }

    #[async_trait]
    impl Namespace for FaultyNamespace {
        async fn stat(&self, path: &StoragePath, fresh: bool) -> Result<SourceDescriptor, StorageRoleFailure> {
            assert!(fresh);
            if let Fault::ObserveMarker(class) = self.fault
                && marker(path)
            {
                return Err(failure(path, class));
            }
            let result = self.inner.stat(path, fresh).await;
            if let Fault::CancelOnMarker(cancel) = &self.fault {
                assert!(marker(path));
                cancel.cancel();
            }
            result
        }

        async fn create_directory(&self, path: &StoragePath) -> Result<(), StorageRoleFailure> {
            if matches!(self.fault, Fault::CreateScopeDelayed) {
                return Err(failure(path, FailureClass::Timeout));
            }
            self.inner.create_directory(path).await?;
            if let Fault::CancelOnCreate(cancel) = &self.fault {
                assert_eq!(path.as_str(), MATRIX_DIR);
                cancel.cancel();
                return std::future::pending().await;
            }
            if matches!(
                (&self.fault, marker(path)),
                (Fault::CreateScopeAck, false) | (Fault::CreateMarkerAck, true)
            ) {
                return Err(failure(path, FailureClass::Timeout));
            }
            Ok(())
        }

        fn list(&self, request: ListRequest) -> ListingStream {
            self.inner.list(request)
        }

        async fn delete(&self, path: &StoragePath) -> Result<(), StorageRoleFailure> {
            self.inner.delete(path).await?;
            if let Fault::LateCell(cell) = &self.fault
                && marker(path)
            {
                fs::create_dir_all(cell).unwrap();
                fs::write(cell.join("payload"), "late matrix write").unwrap();
            }
            if matches!(
                (&self.fault, path.as_str().contains('/'), marker(path)),
                (Fault::DeleteMarkerAck, true, true) | (Fault::DeleteScopeAck, false, false)
            ) {
                return Err(failure(path, FailureClass::Timeout));
            }
            Ok(())
        }

        fn delete_batch_size(&self) -> NonZeroUsize {
            if let Fault::DeleteData(entries, terminal) = &self.fault {
                return NonZeroUsize::new(entries.len() + usize::from(terminal.is_some())).unwrap();
            }
            NonZeroUsize::MIN
        }

        async fn delete_batch(&self, paths: &[StoragePath]) -> Vec<Result<(), StorageRoleFailure>> {
            if let Fault::DeleteData(entries, terminal) = &self.fault {
                assert_eq!(paths.len(), self.delete_batch_size().get());
                let mut results: Vec<_> = paths
                    .iter()
                    .zip(entries)
                    .map(|(path, &class)| Err(failure(path, class)))
                    .collect();
                if let Some(class) = terminal {
                    results.push(Err(StorageRoleFailure::Session(
                        BackendSessionFailure::new(
                            Operation::Namespace,
                            *class,
                            Transience::Unknown,
                            "injected fixture failure",
                        )
                        .unwrap(),
                    )));
                }
                return results;
            }
            let mut results = Vec::with_capacity(paths.len());
            for path in paths {
                results.push(self.delete(path).await);
            }
            results
        }
    }

    fn faulty(storage: &Storage, fault: Fault) -> TestResult<Storage> {
        let unavailable = CapabilityAvailability::Unsupported(UnsupportedReason::new("unused")?);
        Ok(StorageBuilder::new(
            BackendIdentity::new(BackendKind::Local, "cifs-matrix-test")?,
            BackendCapabilities::new(
                unavailable.clone(),
                unavailable.clone(),
                CapabilityAvailability::Supported,
                unavailable,
            ),
        )
        .namespace(Arc::new(FaultyNamespace {
            inner: storage.namespace()?,
            fault,
        }))
        .build()?)
    }

    async fn fixture() -> TestResult<(tempfile::TempDir, PathBuf, PathBuf, OwnedScope, Storage)> {
        let temp = tempdir()?;
        let receipt = temp.path().join("receipt");
        let share = temp.path().join("share");
        fs::create_dir(&share)?;
        OwnedScope::prepare(RUN_ID, &receipt, SHARE)?;
        let owned = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
        let source = local(&share).await?;
        Ok((temp, receipt, share, owned, source))
    }

    #[test]
    fn receipt_pins_the_selected_share() -> TestResult {
        let temp = tempdir()?;
        let receipt = temp.path().join("receipt");
        OwnedScope::prepare(RUN_ID, &receipt, FORK_SHARE)?;
        assert!(matches!(
            OwnedScope::from_receipt(RUN_ID, &receipt, SHARE),
            Err(CifsError::Receipt)
        ));
        let owned = OwnedScope::from_receipt(RUN_ID, &receipt, FORK_SHARE)?;
        assert_eq!(owned.share, FORK_SHARE);
        Ok(())
    }

    #[tokio::test]
    async fn delete_rejects_receipt_from_another_share() -> TestResult {
        let (_temp, receipt, share, mut owned, source) = fixture().await?;
        owned.claim(source.namespace()?.as_ref(), &receipt).await?;
        owned.advance(Phase::Ready, &receipt)?;
        let scope_dir = share.join(&owned.scope);
        assert!(scope_dir.is_dir());
        let error = Action::Delete
            .execute(RUN_ID, Role::Source, &receipt, FORK_SHARE, ready(Ok(source)))
            .await
            .unwrap_err();
        assert_eq!(error.phase, "load_receipt");
        assert!(matches!(error.source, CifsError::Receipt));
        assert!(scope_dir.is_dir());
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_connect_denials_block_the_peer_but_disconnect_allows_retry() -> TestResult {
        for confirm in [false, true] {
            for (message, expected_phase) in [
                ("Unexpected message status: Access Denied (0xc0000022).", Phase::Blocked),
                (
                    "Server returned an error message with status: Logon Failure (0xc000006d).",
                    Phase::Blocked,
                ),
                ("Transport error: Not connected", Phase::Ready),
            ] {
                let (_temp, receipt, share, mut owned, source) = fixture().await?;
                owned.claim(source.namespace()?.as_ref(), &receipt).await?;
                owned.advance(Phase::Ready, &receipt)?;
                let action = if confirm { Action::Confirm } else { Action::Delete };
                let connect_error = BackendConnectError::new(BackendKind::Cifs, message);
                let error = action
                    .execute(RUN_ID, Role::Source, &receipt, SHARE, ready(Err(connect_error.into())))
                    .await
                    .unwrap_err();
                assert_eq!(error.phase, "connect");
                let reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
                assert_eq!(reload.phase, expected_phase, "confirm={confirm}, {message}");
                let retry = Action::Delete
                    .execute(RUN_ID, Role::Destination, &receipt, SHARE, async {
                        assert_eq!(expected_phase, Phase::Ready, "blocked peer attempted to connect");
                        Ok(local(&share).await.unwrap())
                    })
                    .await;
                if expected_phase == Phase::Blocked {
                    assert!(matches!(retry.unwrap_err().source, CifsError::Ownership));
                    assert!(share.join(&owned.scope).is_dir());
                } else {
                    retry?;
                    assert!(!share.join(&owned.scope).exists());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn recursive_delete_denial_outweighs_an_earlier_disconnect() -> TestResult {
        for (entries, terminal) in [
            (vec![FailureClass::Connectivity, FailureClass::PermissionDenied], None),
            (
                vec![FailureClass::Connectivity, FailureClass::PermissionDenied],
                Some(FailureClass::Connectivity),
            ),
            (
                vec![
                    FailureClass::Connectivity,
                    FailureClass::PermissionDenied,
                    FailureClass::Cancelled,
                ],
                None,
            ),
        ] {
            let (_temp, receipt, share, mut owned, source) = fixture().await?;
            owned.claim(source.namespace()?.as_ref(), &receipt).await?;
            owned.advance(Phase::Ready, &receipt)?;
            let data = share.join(&owned.scope).join(MATRIX_DIR);
            fs::create_dir(&data)?;
            for index in 0..(entries.len() + usize::from(terminal.is_some())) {
                fs::write(data.join(format!("entry-{index}")), "inspect")?;
            }
            let fault = Fault::DeleteData(entries, terminal);
            let error = owned
                .cleanup(&faulty(&source, fault)?, &receipt, Role::Source)
                .await
                .unwrap_err();
            assert_eq!(error.phase, "delete_data");
            assert!(
                matches!(error.source, CifsError::DeleteEntry(ref entry) if entry.class() == FailureClass::PermissionDenied),
                "{error:?}"
            );
            let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
            assert_eq!(reload.phase, Phase::Blocked);
            let peer = local(&share).await?;
            assert!(matches!(
                reload
                    .cleanup(&peer, &receipt, Role::Destination)
                    .await
                    .unwrap_err()
                    .source,
                CifsError::Ownership
            ));
            assert_eq!(fs::read_to_string(data.join("entry-0"))?, "inspect");
        }
        Ok(())
    }

    #[tokio::test]
    async fn recursive_delete_terminal_authentication_failure_blocks_the_peer() -> TestResult {
        let (_temp, receipt, share, mut owned, source) = fixture().await?;
        owned.claim(source.namespace()?.as_ref(), &receipt).await?;
        owned.advance(Phase::Ready, &receipt)?;
        let data = share.join(&owned.scope).join(MATRIX_DIR);
        fs::create_dir(&data)?;
        fs::write(data.join("entry"), "inspect")?;
        let fault = Fault::DeleteData(vec![], Some(FailureClass::Authentication));
        let error = owned
            .cleanup(&faulty(&source, fault)?, &receipt, Role::Source)
            .await
            .unwrap_err();
        assert!(matches!(
            error.source,
            CifsError::DeleteTerminal(DeleteTreeTerminalFailure::Session(ref session))
                if session.class() == FailureClass::Authentication
        ));
        let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
        assert_eq!(reload.phase, Phase::Blocked);
        let peer = local(&share).await?;
        assert!(matches!(
            reload
                .cleanup(&peer, &receipt, Role::Destination)
                .await
                .unwrap_err()
                .source,
            CifsError::Ownership
        ));
        assert_eq!(fs::read_to_string(data.join("entry"))?, "inspect");
        Ok(())
    }

    #[tokio::test]
    async fn recursive_delete_disconnect_and_cancellation_allow_peer_cleanup() -> TestResult {
        for last_class in [FailureClass::Timeout, FailureClass::Cancelled] {
            let (_temp, receipt, share, mut owned, source) = fixture().await?;
            owned.claim(source.namespace()?.as_ref(), &receipt).await?;
            owned.advance(Phase::Ready, &receipt)?;
            let data = share.join(&owned.scope).join(MATRIX_DIR);
            fs::create_dir(&data)?;
            fs::write(data.join("entry-0"), "inspect")?;
            fs::write(data.join("entry-1"), "inspect")?;
            let fault = Fault::DeleteData(vec![FailureClass::Connectivity, last_class], None);
            let error = owned
                .cleanup(&faulty(&source, fault)?, &receipt, Role::Source)
                .await
                .unwrap_err();
            if last_class == FailureClass::Cancelled {
                assert!(matches!(error.source, CifsError::Cancelled));
            } else {
                assert!(matches!(
                    error.source,
                    CifsError::DeleteEntry(ref entry) if entry.class() == FailureClass::Connectivity
                ));
            }
            let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
            assert_eq!(reload.phase, Phase::Ready);
            let peer = local(&share).await?;
            reload.cleanup(&peer, &receipt, Role::Destination).await?;
            assert!(!share.join(&owned.scope).exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn collision_and_unconfirmed_scope_create_never_authorize_recursive_delete() -> TestResult {
        for collide in [true, false] {
            let (_temp, receipt, share, mut owned, source) = fixture().await?;
            let root = share.join(&owned.scope);
            if collide {
                fs::create_dir(&root)?;
            }
            let source = faulty(&source, Fault::CreateScopeAck)?;
            let error = owned.claim(source.namespace()?.as_ref(), &receipt).await.unwrap_err();
            assert_eq!(error.phase, "create_scope");
            let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
            assert_eq!(reload.phase, Phase::Creating);
            assert!(OwnedScope::from_receipt("release-100-1", &receipt, SHARE).is_err());
            let sentinel = root.join(MATRIX_DIR).join("foreign-data");
            fs::create_dir_all(sentinel.parent().unwrap())?;
            fs::write(&sentinel, "peer data")?;
            assert!(matches!(
                reload
                    .cleanup(&source, &receipt, Role::Source)
                    .await
                    .unwrap_err()
                    .source,
                CifsError::ClaimOutcomeUnknown
            ));
            assert_eq!(fs::read_to_string(sentinel)?, "peer data");
        }
        Ok(())
    }

    #[tokio::test]
    async fn absent_scope_cannot_clear_an_unconfirmed_create_that_commits_later() -> TestResult {
        let (_temp, receipt, share, mut owned, source) = fixture().await?;
        let peer = local(&share).await?;
        owned.cleanup(&source, &receipt, Role::Source).await?;
        let fault = faulty(&source, Fault::CreateScopeDelayed)?;
        let error = owned.claim(fault.namespace()?.as_ref(), &receipt).await.unwrap_err();
        assert_eq!(error.phase, "create_scope");
        for (endpoint, role) in [(&source, Role::Source), (&peer, Role::Destination)] {
            let mut receipt_state = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
            assert_eq!(receipt_state.phase, Phase::Creating);
            assert!(!share.join(&owned.scope).exists());
            assert!(matches!(
                receipt_state
                    .cleanup(endpoint, &receipt, role)
                    .await
                    .unwrap_err()
                    .source,
                CifsError::ClaimOutcomeUnknown
            ));
            assert!(matches!(
                receipt_state.confirm_absence(endpoint).await.unwrap_err().source,
                CifsError::ClaimOutcomeUnknown
            ));
        }
        let late_scope = share.join(&owned.scope);
        fs::create_dir(&late_scope)?;
        assert!(owned.cleanup(&peer, &receipt, Role::Destination).await.is_err());
        assert!(late_scope.exists());
        Ok(())
    }

    #[tokio::test]
    async fn cell_create_ack_survives_connection_failure() -> TestResult {
        // 单独捕获驱动的公开诊断，避免并行测试的 stderr 混入。
        if env::var_os("MATRIX_CELL_DIAGNOSTIC_CHILD").is_some() {
            let (_temp, _receipt, share, _owned, storage) = fixture().await?;
            let marker = StoragePath::new(".owner-fixture")?;
            fs::create_dir(share.join(marker.as_str()))?;
            let role = Role::Destination;
            let cell = cell_path(role, "local__cifs_fas2750")?;
            prepare_cell(role, &storage, &marker, &cell, &CancellationToken::new()).await?;
            assert!(share.join(cell.as_str()).is_dir());
            let error = BackendConnectError::new(BackendKind::Cifs, "Transport error: Not connected");
            report_failure(role, &at::<(), _>("connect_cell", Err(error)));
            return Ok(());
        }
        let output = Command::new(env::current_exe()?)
            .args([
                "--exact",
                "cifs::tests::cell_create_ack_survives_connection_failure",
                "--nocapture",
            ])
            .env("MATRIX_CELL_DIAGNOSTIC_CHILD", "1")
            .output()?;
        let stderr = String::from_utf8(output.stderr)?;
        assert!(output.status.success(), "{stderr}");
        let diagnostics: Vec<serde_json::Value> = stderr
            .lines()
            .filter_map(|line| line.strip_prefix("MATRIX_DIAGNOSTIC="))
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        assert_eq!(diagnostics.len(), 2, "{stderr}");
        assert_eq!(diagnostics[0]["phase"], "create_cell");
        assert_eq!(diagnostics[0]["role"], "destination");
        assert_eq!(diagnostics[0]["endpoint"], "10.128.61.103");
        assert_eq!(diagnostics[0]["write_outcome"], "acknowledged");
        assert_eq!(diagnostics[1]["phase"], "connect_cell");
        assert_eq!(diagnostics[1]["class"], "Connectivity");
        assert_eq!(diagnostics[1]["write_outcome"], "not_indicated");
        Ok(())
    }

    #[tokio::test]
    async fn cell_cancellation_stops_new_creates_and_keeps_inflight_outcomes_unknown() -> TestResult {
        for during_create in [false, true] {
            let (_temp, _receipt, share, _owned, storage) = fixture().await?;
            let marker = StoragePath::new(".owner-fixture")?;
            fs::create_dir(share.join(marker.as_str()))?;
            let cancel = CancellationToken::new();
            let fault = if during_create {
                Fault::CancelOnCreate(cancel.clone())
            } else {
                Fault::CancelOnMarker(cancel.clone())
            };
            let storage = faulty(&storage, fault)?;
            let cell = cell_path(Role::Source, "cifs_fas2750__local")?;
            let error = prepare_cell(Role::Source, &storage, &marker, &cell, &cancel)
                .await
                .unwrap_err();
            assert!(matches!(error.source, CifsError::Cancelled));
            assert_eq!(
                error.phase,
                if during_create { "create_cell" } else { "observe_marker" }
            );
            assert_eq!(share.join(MATRIX_DIR).exists(), during_create);
            assert!(!share.join(cell.as_str()).exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn committed_marker_create_with_a_lost_reply_is_reconciled() -> TestResult {
        let (_temp, receipt, share, mut owned, source) = fixture().await?;
        let fault = faulty(&source, Fault::CreateMarkerAck)?;
        let error = owned.claim(fault.namespace()?.as_ref(), &receipt).await.unwrap_err();
        assert_eq!(error.phase, "create_marker");
        let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
        assert_eq!(reload.phase, Phase::Created);
        reload.cleanup(&source, &receipt, Role::Source).await?;
        assert!(!share.join(&owned.scope).exists());
        Ok(())
    }

    #[tokio::test]
    async fn lost_marker_or_scope_delete_reply_is_recoverable_from_a_second_connection() -> TestResult {
        for (fault, phase) in [
            (Fault::DeleteMarkerAck, "delete_marker"),
            (Fault::DeleteScopeAck, "delete_scope"),
        ] {
            let (_temp, receipt, share, mut owned, source) = fixture().await?;
            owned.claim(source.namespace()?.as_ref(), &receipt).await?;
            let destination = local(&share).await?;
            let (_, marker) = owned.paths()?;
            verify_marker(destination.namespace()?.as_ref(), &marker).await?;
            owned.advance(Phase::Ready, &receipt)?;
            let data = share.join(&owned.scope).join(MATRIX_DIR).join("cell");
            fs::create_dir_all(&data)?;
            fs::write(data.join("payload"), "matrix")?;
            let sentinel = share.join("peer-file");
            fs::write(&sentinel, "peer data")?;
            let error = owned
                .cleanup(&faulty(&source, fault)?, &receipt, Role::Source)
                .await
                .unwrap_err();
            assert_eq!(error.phase, phase);
            let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
            assert_eq!(reload.phase, Phase::FinalizingReady);
            if phase == "delete_marker" {
                assert!(matches!(
                    reload.confirm_absence(&destination).await.unwrap_err().source,
                    CifsError::ScopeRemaining
                ));
                assert!(share.join(&owned.scope).exists());
            }
            reload.cleanup(&destination, &receipt, Role::Destination).await?;
            reload.confirm_absence(&source).await?;
            assert!(!share.join(&owned.scope).exists());
            assert_eq!(fs::read_to_string(sentinel)?, "peer data");
            assert!(receipt.exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn late_cell_create_after_marker_deletion_is_reconciled_by_the_peer() -> TestResult {
        let (_temp, receipt, share, mut owned, source) = fixture().await?;
        owned.claim(source.namespace()?.as_ref(), &receipt).await?;
        let destination = local(&share).await?;
        let (_, marker) = owned.paths()?;
        verify_marker(destination.namespace()?.as_ref(), &marker).await?;
        owned.advance(Phase::Ready, &receipt)?;

        let cell = share
            .join(&owned.scope)
            .join(cell_path(Role::Source, "cifs_fas2750__local")?.as_str());
        let peer_file = share.join("peer-file");
        fs::write(&peer_file, "peer data")?;
        let source = faulty(&source, Fault::LateCell(cell.clone()))?;
        let failure = owned.cleanup(&source, &receipt, Role::Source).await.unwrap_err();
        assert_eq!(failure.phase, "delete_scope");
        assert!(!share.join(marker.as_str()).exists());
        assert_eq!(fs::read_to_string(cell.join("payload"))?, "late matrix write");

        let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
        assert_eq!(reload.phase, Phase::FinalizingReady);
        reload.cleanup(&destination, &receipt, Role::Destination).await?;
        reload.confirm_absence(&source).await?;
        assert_eq!(fs::read_to_string(peer_file)?, "peer data");
        Ok(())
    }

    #[tokio::test]
    async fn transport_failure_observing_marker_allows_peer_cleanup() -> TestResult {
        for class in [FailureClass::Connectivity, FailureClass::Timeout] {
            let (_temp, receipt, share, mut owned, source) = fixture().await?;
            owned.claim(source.namespace()?.as_ref(), &receipt).await?;
            owned.advance(Phase::Ready, &receipt)?;
            let fault = faulty(&source, Fault::ObserveMarker(class))?;
            let error = owned.cleanup(&fault, &receipt, Role::Source).await.unwrap_err();
            assert_eq!(error.phase, "observe_marker");
            let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
            reload
                .cleanup(&local(&share).await?, &receipt, Role::Destination)
                .await?;
            reload.confirm_absence(&source).await?;
            assert!(!share.join(&owned.scope).exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn peer_cannot_resume_cleanup_after_a_denied_or_missing_marker() -> TestResult {
        for denied in [true, false] {
            let (_temp, receipt, share, mut owned, source) = fixture().await?;
            owned.claim(source.namespace()?.as_ref(), &receipt).await?;
            owned.advance(Phase::Ready, &receipt)?;
            let (_, marker) = owned.paths()?;
            let marker = share.join(marker.as_str());
            let data = share.join(&owned.scope).join(MATRIX_DIR);
            fs::create_dir(&data)?;
            fs::write(data.join("sentinel"), "inspect")?;
            let source = if denied {
                faulty(&source, Fault::ObserveMarker(FailureClass::PermissionDenied))?
            } else {
                fs::remove_dir(&marker)?;
                source
            };
            let error = owned.cleanup(&source, &receipt, Role::Source).await.unwrap_err();
            assert_eq!(error.phase, if denied { "observe_marker" } else { "check_ownership" });
            if !denied {
                fs::create_dir(&marker)?;
            }
            let peer = local(&share).await?;
            for role in [Role::Destination, Role::Source] {
                let mut reload = OwnedScope::from_receipt(RUN_ID, &receipt, SHARE)?;
                assert!(reload.cleanup(&peer, &receipt, role).await.is_err());
                assert_eq!(fs::read_to_string(data.join("sentinel"))?, "inspect");
                assert!(marker.is_dir());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ready_scope_with_missing_or_unreadable_marker_and_finalizing_with_data_fail_closed() -> TestResult {
        let (_temp, receipt, share, mut owned, source) = fixture().await?;
        owned.claim(source.namespace()?.as_ref(), &receipt).await?;
        owned.advance(Phase::Ready, &receipt)?;
        let (_, marker) = owned.paths()?;
        let sentinel = share.join(&owned.scope).join(MATRIX_DIR).join("sentinel");
        fs::create_dir_all(sentinel.parent().unwrap())?;
        fs::write(&sentinel, "peer data")?;
        let denied = faulty(&source, Fault::ObserveMarker(FailureClass::PermissionDenied))?;
        assert_eq!(
            owned.cleanup(&denied, &receipt, Role::Source).await.unwrap_err().phase,
            "observe_marker"
        );
        fs::remove_dir(share.join(marker.as_str()))?;
        assert_eq!(
            owned.cleanup(&source, &receipt, Role::Source).await.unwrap_err().phase,
            "check_ownership"
        );
        owned.advance(Phase::Finalizing, &receipt)?;
        assert_eq!(
            owned.cleanup(&source, &receipt, Role::Source).await.unwrap_err().phase,
            "check_ownership"
        );
        assert_eq!(fs::read_to_string(sentinel)?, "peer data");
        Ok(())
    }
}
