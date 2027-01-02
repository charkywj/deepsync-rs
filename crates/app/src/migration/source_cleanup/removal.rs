//! 单项删源的安全检查。先确认证据对应的目标，再复核源身份和所需内容，最后删除单项。
use super::{SourceCleanupCheck, can_stream_files, content, ready_files, verification::verify_source_metadata};
use crate::error::{Result, StorageError};
use crate::migration::file_copy::{
    CopiedPublication,
    metadata::{MetadataUse, copied_metadata_plan, ownership_error},
    namespace::read_only,
    selection::unrepresentable_object,
};
use crate::storage_factory::StorageContext;
use data_mover::model::{EntryKind, ObservedEntry, SourceVersion, VersionRecord};
use data_mover::storage::SourceDescriptor;
use task_model::observation::ObservedView;

pub(super) async fn remove_entry(
    source: &StorageContext, destination: &StorageContext, entry: &ObservedEntry, check: &SourceCleanupCheck,
    published: Option<CopiedPublication>,
) -> Result<()> {
    // 存储根和虚拟目录不是本次传输拥有的可删除实体。
    if entry.path().as_str().is_empty() || unrepresentable_object(entry, destination).is_some() {
        return Ok(());
    }
    let version_index = match entry.history() {
        Some(history)
            if entry.kind() == EntryKind::File
                && history.records().len() == 1
                && history.current().is_some_and(VersionRecord::is_latest)
                && !read_only(
                    Some(&check.cancel),
                    destination.storage().staged_destination()?.keeps_history(),
                )
                .await? =>
        {
            Some(0)
        }
        Some(_) => {
            // 历史目标仍须逐个绑定核验全部所需版本，不能凭一行就绪事实授权整 key 清理。
            return Err(StorageError::PermanentVersionCleanupUnavailable {
                path: entry.path().clone(),
            }
            .into());
        }
        None => None,
    };
    if source.storage().holds_directory_objects() && entry.kind() == EntryKind::Directory {
        if entry.directory_marker_object().is_some() {
            return Err(StorageError::DirectoryMarkerCleanupUnavailable {
                path: entry.path().clone(),
            }
            .into());
        }
        // 纯前缀没有可删除实体；子对象各自核验，绝不把前缀递归删除。
        return Ok(());
    }
    // 只核验目标与复制时捕获的原始事实；删源改变的目录 mtime 和已经消失的源项不回写目标。
    let view = ObservedView { entry, version_index };
    // 旧代次确认和相同属性无法识别等长替换。没有本轮数据发布凭据时，删源前必须核对两端内容。
    let verify_content = check.verify_content || published.is_none();
    let target = confirm_destination(source, destination, view, check, published).await?;
    // 历史容器的属性不代表最新版本；按扫描时捕获的该版本原值复核当前源。
    let expected = version_index.map(|_| entry.clone().with_metadata(view.metadata().clone()));
    if !verify_source_metadata(source, expected.as_ref().unwrap_or(entry), check).await? {
        if version_index.is_some() {
            // 当前不可见不证明全部历史已清空，也不能据此忽略刚出现的删除标记。
            return Err(StorageError::SourceHistoryCurrentUnconfirmed {
                path: entry.path().clone(),
            }
            .into());
        }
        return Ok(());
    }
    if verify_content && entry.kind() == EntryKind::File {
        content::verify(source, destination, entry, &target, check, false).await?;
    }
    if check.cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    // 仅删除文件、链接本身或空目录；过滤掉或并发新增的子项会阻止目录删除。
    source
        .storage()
        .namespace()?
        .purge_observed(entry, check.cancel.clone())
        .await
        .map_err(|source| StorageError::SourcePurgeRefused {
            path: entry.path().clone(),
            source,
        })?;
    Ok(())
}

/// 就绪发布和重新读取两条路径都必须通过类型、大小、链接与持久性检查。
async fn confirm_destination(
    source: &StorageContext, destination: &StorageContext, view: ObservedView<'_>, check: &SourceCleanupCheck,
    published: Option<CopiedPublication>,
) -> Result<SourceDescriptor> {
    let entry = view.entry;
    let target = match published {
        Some(published) => {
            if !ready_files::ordinary_file(entry) || !can_stream_files(source, destination) {
                return Err(StorageError::TargetPublicationChanged {
                    path: entry.path().clone(),
                    source: None,
                }
                .into());
            }
            published.into_target(entry)?
        }
        None => copied_metadata_plan(destination.storage(), view, MetadataUse::SourceCleanup)?
            .verify_published(
                destination.storage(),
                entry.path(),
                &SourceVersion::Current,
                None,
                None,
                check.cancel.clone(),
            )
            .await
            .map_err(|error| ownership_error(error.into(), destination.storage().kind(), view))?,
    };
    if target.kind != entry.kind() || (entry.kind() == EntryKind::File && target.size != entry.size()) {
        return Err(StorageError::TargetPublicationChanged {
            path: entry.path().clone(),
            source: None,
        }
        .into());
    }
    if entry.kind() == EntryKind::Symlink
        && Some(
            &read_only(
                Some(&check.cancel),
                destination.storage().namespace()?.read_link(entry.path()),
            )
            .await?,
        ) != entry.symlink_target()
    {
        return Err(StorageError::TargetPublicationChanged {
            path: entry.path().clone(),
            source: None,
        }
        .into());
    }
    // 可读且校验一致不代表已落盘；包括仅更新属性、未重新复制的数据和目录。
    destination
        .storage()
        .namespace()?
        .persist_observed(&target, check.cancel.clone())
        .await
        .map_err(|source| StorageError::TargetPersistenceUnconfirmed {
            path: entry.path().clone(),
            source,
        })?;
    Ok(target)
}
