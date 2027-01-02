#![recursion_limit = "256"]

//! 产品任务入口。调用方提交扫描、迁移、校验或删除请求，执行、统计和收尾由应用层协调。
//! 共享的任务事实、迁移决策和报告契约见 `task_model`。

// 对外任务用例
#[cfg(windows)]
pub mod ace;
pub mod deletion;
pub mod integrity_check;
pub mod migration;
pub mod scan;

// 执行环境与事件交付
pub mod broadcast;
mod byte_resume;
pub mod callback;
pub mod config;
mod consumer;
mod copy_bytes;
mod dir_walker;
pub mod error;
mod job_execution;
pub use job_execution::{TaskCleanup, clear_task};
pub mod storage_factory;
mod tar_pack;
mod task_stream;

/// 公共 API 的 prelude 模块
///
/// 用户可以通过 `use app::prelude::*` 来导入最常用的类型，
/// 简化应用开发过程中的导入语句
pub mod prelude {
    /// `QoS` 带宽解析函数
    pub use data_mover::qos::parse_bandwidth_string;

    /// Windows ACL相关功能（仅Windows平台可用）
    #[cfg(windows)]
    pub use crate::ace::{copy_aces, list_security_info};
    pub use crate::config::SyncJobConfig;
    pub use crate::deletion::delete_tree;
    /// 错误处理类型
    pub use crate::error::{AppError, Result};
    /// 完整性检查
    pub use crate::integrity_check::integrity_check;
    /// 文件复制功能
    pub use crate::migration::sync;
    /// 文件扫描功能
    pub use crate::scan::{ScanRequest, scan};
}

#[cfg(all(test, unix))]
#[path = "../../../tests/support/copy_metadata_log.rs"]
mod copy_metadata_log;

#[cfg(test)]
#[path = "../../../tests/support/observed.rs"]
mod observed_fixtures;

#[cfg(test)]
mod storage_tests;

#[cfg(all(test, target_os = "linux"))]
mod copy_progress_real_tests;
#[cfg(test)]
#[path = "../../../tests/support/migration.rs"]
mod migration_fixtures;
