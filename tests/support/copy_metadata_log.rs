//! 实验驱动会丢弃成功进程的输出，每次执行另留一份独立的元数据告警记录。
use std::fs::create_dir_all;
use std::io::{self, stderr};
use std::path::{Path, PathBuf};

use tempfile::Builder;
use tracing::Subscriber;
use tracing_subscriber::fmt;
use tracing_subscriber::fmt::writer::MakeWriterExt;

pub fn subscriber(job_dir: &Path) -> io::Result<(impl Subscriber + Send + Sync, PathBuf)> {
    create_dir_all(job_dir)?;
    let (file, path) = Builder::new()
        .prefix("copy-metadata-")
        .suffix(".log")
        .tempfile_in(job_dir)?
        .keep()?;
    let subscriber = fmt()
        .with_env_filter("app::migration::file_copy::metadata=warn")
        .with_ansi(false)
        .with_writer(stderr.and(file))
        .finish();
    Ok((subscriber, path))
}
