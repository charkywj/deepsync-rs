//! 只读核对一个 NFS 条目的当前数字权限事实，使用迁移相同的原生观察接口。
use std::env;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use app::error::StorageError;
use app::scan::observe_path;
use app::storage_factory::{CreateStorageOptions, backend_kind_from_location, create_storage};
use data_mover::model::{BackendKind, FailureClass, MetadataObservation, Transience};
use data_mover::storage::StorageRoleFailure;
use task_model::ObservedEntryExt;
use thiserror::Error;
use tokio::time::{Instant, timeout_at};

#[derive(Debug, Error)]
enum ProbeError {
    #[error("请设置 NFS_ROOT 为任务的 NFS URL，并指定单个相对路径。检查根目录时传入空字符串。")]
    Usage,
    #[error("打开 NFS 端点失败{}", failure_details(.0))]
    Open(#[source] StorageError),
    #[error("读取 NFS 条目失败{}", failure_details(.0))]
    Read(#[source] StorageError),
    #[error("数字属主属性读取失败（{class:?}，{transience:?}），不能据此判断身份映射")]
    Observation {
        class: FailureClass,
        transience: Transience,
    },
    #[error("打开 NFS 端点超时")]
    OpenTimeout,
    #[error("读取 NFS 权限超时")]
    ReadTimeout,
}

// 只显示错误分类，避免底层错误携带端点或请求信息。
fn failure_details(error: &StorageError) -> String {
    let (class, transience) = match error {
        StorageError::BackendConnect(connect) => match connect.session_failure() {
            Some(cause) => (cause.class(), cause.transience()),
            None => return String::new(),
        },
        StorageError::Role(StorageRoleFailure::Entry(cause)) => (cause.class(), cause.transience()),
        StorageError::Role(StorageRoleFailure::Session(cause)) => (cause.class(), cause.transience()),
        _ if error.is_not_found() => return "（条目不存在）".into(),
        _ => return String::new(),
    };
    format!("（{class:?}，{transience:?}）")
}

fn numeric_id(value: Option<u32>) -> String {
    value.map_or_else(|| "unknown".into(), |id| id.to_string())
}

async fn inspect() -> Result<(), ProbeError> {
    let root = env::var("NFS_ROOT").map_err(|_| ProbeError::Usage)?;
    let mut args = env::args_os().skip(1);
    let path = args.next().ok_or(ProbeError::Usage)?;
    if args.next().is_some() || backend_kind_from_location(&root) != BackendKind::Nfs {
        return Err(ProbeError::Usage);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    let storage = timeout_at(deadline, create_storage(&root, CreateStorageOptions::new(None, false)))
        .await
        .map_err(|_| ProbeError::OpenTimeout)?
        .map_err(ProbeError::Open)?;
    let entry = timeout_at(deadline, observe_path(storage.storage(), Path::new(&path)))
        .await
        .map_err(|_| ProbeError::ReadTimeout)?
        .map_err(ProbeError::Read)?;
    if let MetadataObservation::Failed { class, transience } = entry.metadata().ownership_mode() {
        return Err(ProbeError::Observation {
            class: *class,
            transience: *transience,
        });
    }
    let uid = numeric_id(entry.get_uid());
    let gid = numeric_id(entry.get_gid());
    let mode = entry
        .get_mode()
        .map_or_else(|| "unknown".into(), |mode| format!("{:04o}", mode & 0o7777));
    println!("UID={uid} GID={gid} mode={mode}");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match inspect().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
