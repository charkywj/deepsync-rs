//! 真实回调验收通过与 CLI 共用的单进程和双进程迁移入口。
use std::{env, path::Path};

use app::{callback::CallbackEndpoint, config::SyncJobConfig, migration::sync};
#[cfg(feature = "remote")]
use rustls::crypto::ring::default_provider;
use task_model::{SourceCleanupPolicy, TransferMode};
use tokio_util::sync::CancellationToken;
use tracing::subscriber::set_global_default;
use utils::app_config::{AppConfig, ConfigScope};

#[path = "../../../tests/support/copy_metadata_log.rs"]
mod copy_metadata_log;

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn request(scope: ConfigScope) -> TestResult<SyncJobConfig> {
    let config = env::var("LAB_COPY_RESULT_CONFIG")?;
    AppConfig::init(
        Some(include_str!("../../cli/src/resources/default_config.toml")),
        Some(Path::new(&config)),
        scope,
    )?;
    let job_dir = env::var("LAB_COPY_RESULT_JOB_DIR")?;
    let config = AppConfig::fetch()?;
    Ok(SyncJobConfig {
        job_id: "mig_result".into(),
        job_dir,
        src_path: env::var("LAB_COPY_RESULT_SOURCE")?,
        dest_path: env::var("LAB_COPY_RESULT_TARGET")?,
        source_cleanup: SourceCleanupPolicy::from_reserved(config.sync.is_source_reserved),
        enable_integrity_check: true,
        enable_acl: false,
        r#match: None,
        exclude: None,
        qos: None,
        peak_qos_rate: config.sync.peak_qos_rate.unwrap_or(2.0),
        block_size: None,
        delta_size_threshold: None,
        file_list: None,
        iops: None,
        packaged: false,
        package_depth: 0,
        raw_command_line: "copy generation callback lab".into(),
        progress_callback_url: Some(CallbackEndpoint::parse(&env::var("LAB_COPY_RESULT_CALLBACK")?)?),
        transfer_mode: TransferMode::Direct,
        delete_target: false,
        concurrency: None,
    })
}

#[tokio::test]
#[ignore = "requires the isolated copy generation lab"]
async fn copy_generation_callback_entrypoint() -> TestResult<()> {
    let mut job = request(ConfigScope::All)?;
    let (subscriber, path) = copy_metadata_log::subscriber(Path::new(&job.job_dir))?;
    set_global_default(subscriber)?;
    eprintln!("copy metadata log: {}", path.display());
    if env::var_os("LAB_COPY_RESULT_RESUME").is_some() {
        job.transfer_mode = TransferMode::Checkpoint;
        job.qos = env::var("LAB_COPY_RESULT_QOS").ok();
    }
    sync(job, CancellationToken::new(), &AppConfig::fetch()?, None).await?;
    Ok(())
}

#[cfg(feature = "remote")]
#[tokio::test]
#[ignore = "requires the isolated remote terminal lab"]
async fn remote_interruption_callback_entrypoint() -> TestResult<()> {
    use app::{error::AppError, migration::remote::send};
    use tokio::signal::ctrl_c;

    let _ = default_provider().install_default();
    let mut job = request(ConfigScope::WithoutDatabase)?;
    job.delete_target = true;
    let addr = env::var("LAB_REMOTE_ADDR")?;
    let cert = std::fs::read(env::var("LAB_REMOTE_CERT")?)?;
    let cancel = CancellationToken::new();
    let token = env::var("LAB_REMOTE_TOKEN")?;
    let work = send(&job, &addr, Some(&cert), Some(&token), cancel.clone());
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => panic!("sender exited before signal {result:?}"),
        signal = ctrl_c() => signal?,
    }
    cancel.cancel();
    let Err(error) = work.await else {
        panic!("interrupted mirror cannot succeed")
    };
    assert!(
        matches!(error, AppError::SenderSessionStage { ref source, .. }
        if matches!(**source, AppError::RemoteSenderInterrupted)),
        "{error:?}"
    );
    Ok(())
}
