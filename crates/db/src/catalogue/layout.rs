//! 通用目录的部署差异：业务查询复用同一投影，集群 DDL 和物理表名只在这里出现。

use clickhouse::Client;
use tokio::sync::MutexGuard;
use uuid::Uuid;

use super::ClickHouseDatabase;
use super::lifecycle::CopyFactRange;
use crate::config::ClickHouseConfig;
use crate::error::{DatabaseError, Result};
use crate::schema::identifier;
use crate::schema::records::ExcludeRecord;

// 普通请求默认禁用去重；只有显式 token 的写入启用该建表能力。
pub(super) const SINGLE_WRITE_SETTINGS: &str = "non_replicated_deduplication_window=10000";

#[derive(Clone)]
pub(super) struct ClusterCatalogue {
    cluster: String,
    database: String,
    job_id: String,
}

#[derive(Clone, Copy)]
pub(super) enum CatalogueEngine {
    Replacing,
    ReplacingVersion(&'static str),
    MergeTree,
}

impl CatalogueEngine {
    fn name(self, replicated: bool) -> &'static str {
        match (self, replicated) {
            (Self::Replacing | Self::ReplacingVersion(_), false) => "ReplacingMergeTree",
            (Self::Replacing | Self::ReplacingVersion(_), true) => "ReplicatedReplacingMergeTree",
            (Self::MergeTree, false) => "MergeTree",
            (Self::MergeTree, true) => "ReplicatedMergeTree",
        }
    }

    fn version(self) -> Result<String> {
        match self {
            Self::ReplacingVersion(column) => identifier(column),
            Self::Replacing | Self::MergeTree => Ok(String::new()),
        }
    }
}

impl ClusterCatalogue {
    pub(super) fn from_config(config: &ClickHouseConfig, job_id: &str) -> Result<Option<Self>> {
        let cluster = config.cluster_name()?;
        cluster
            .map(|cluster| {
                identifier(&config.database)?;
                Ok(Self {
                    cluster: cluster.into(),
                    database: config.database.clone(),
                    job_id: job_id.into(),
                })
            })
            .transpose()
    }

    pub(super) fn client(&self, client: Client) -> Client {
        client
            .with_option("insert_distributed_sync", "1")
            .with_option("async_insert", "0")
            .with_option("insert_quorum", "auto")
            .with_option("insert_quorum_parallel", "0")
            .with_option("select_sequential_consistency", "1")
            .with_option("prefer_localhost_replica", "0")
            .with_option("load_balancing", "in_order")
            .with_option("skip_unavailable_shards", "0")
            .with_option("distributed_product_mode", "global")
            .with_option("distributed_ddl_task_timeout", "60")
    }

    fn local(table: &str) -> Result<String> {
        identifier(&format!("__catalogue_{table}"))
    }

    fn on_cluster(&self) -> Result<String> {
        Ok(format!("ON CLUSTER {}", identifier(&self.cluster)?))
    }

    fn create_statements(
        &self, table: &str, columns: &str, order: &str, engine: CatalogueEngine, identity: Option<&str>,
    ) -> Result<[String; 2]> {
        let local = Self::local(table)?;
        let public = identifier(table)?;
        let on_cluster = self.on_cluster()?;
        // 普通目录重建使用独立 Keeper 路径；持久表显式绑定身份以便重试部分 DDL。
        let table_id = identity.map_or_else(
            || Uuid::new_v4().simple().to_string(),
            |identity| {
                let mut hash = blake3::Hasher::new();
                hash.update(b"terrasync/persistent-table/v1\0");
                hash.update(&(self.cluster.len() as u64).to_le_bytes());
                hash.update(self.cluster.as_bytes());
                hash.update(identity.as_bytes());
                hash.finalize().to_hex().to_string()
            },
        );
        let path = format!("/terrasync/catalogue/{}/{}/{{shard}}", self.database, table_id);
        let version = engine.version()?;
        let version = if version.is_empty() {
            version
        } else {
            format!(", {version}")
        };
        let engine = engine.name(true);
        let local_sql = format!(
            "CREATE TABLE IF NOT EXISTS {local} {on_cluster} ({columns}) ENGINE = {engine}('{path}', '{{replica}}'{version}) \
             ORDER BY {order} SETTINGS allow_nullable_key = 1"
        );
        // 同一 job 的所有目录表落在同一 shard，跨表比较不会拆散相同路径或硬链接。
        let public_sql = format!(
            "CREATE TABLE IF NOT EXISTS {public} {on_cluster} AS {local} \
             ENGINE = Distributed(?, ?, ?, cityHash64(?))"
        );
        Ok([local_sql, public_sql])
    }
}

impl ClickHouseDatabase {
    pub(super) fn catalogue_write_client(&self, client: &Client) -> Client {
        if self.catalogue_cluster.is_some() {
            // 0/1 代次会复用相同 payload，但新一轮确认不能被历史 block 去重吞掉。
            client
                .clone()
                .with_option("insert_deduplication_token", Uuid::new_v4().to_string())
        } else {
            client.clone()
        }
    }
    pub(super) async fn catalogue_write_guard(&self) -> Option<MutexGuard<'_, ()>> {
        if self.catalogue_cluster.is_some() {
            Some(self.generation_lifecycle.writes.lock().await)
        } else {
            None
        }
    }

    pub(super) async fn create_catalogue_exclusions(&self, table: &str) -> Result<()> {
        if self.catalogue_cluster.is_none() {
            self.execute(
                &format!(
                    "CREATE TABLE {table} (relative_path String, version_id String,data_unchanged Bool) ENGINE = Memory"
                ),
                &[],
            )
            .await?;
            return Ok(());
        }
        self.create_catalogue_table(
            table,
            "relative_path String, version_id String,data_unchanged Bool",
            "(relative_path, version_id)",
            CatalogueEngine::MergeTree,
        )
        .await
    }

    pub(super) async fn write_catalogue_exclusions(&self, table: &str, paths: &[(String, String, bool)]) -> Result<()> {
        let _write = self.catalogue_write_guard().await;
        let client = self.catalogue_write_client(&self.sync_client);
        let mut insert = client.insert::<ExcludeRecord<'_>>(table).await?;
        for (path, version, data_unchanged) in paths {
            insert
                .write(&ExcludeRecord {
                    relative_path: path.as_str(),
                    version_id: version.as_str(),
                    data_unchanged: *data_unchanged,
                })
                .await?;
        }
        insert.end().await?;
        Ok(())
    }

    pub(super) async fn create_catalogue_table(
        &self, table: &str, columns: &str, order: &str, engine: CatalogueEngine,
    ) -> Result<()> {
        self.create_catalogue_table_identified(table, columns, order, engine, None)
            .await
    }

    /// 持久通知表使用稳定建表身份，部分集群 DDL 重试时不能分裂 Keeper 路径。
    pub(super) async fn create_catalogue_table_identified(
        &self, table: &str, columns: &str, order: &str, engine: CatalogueEngine, identity: Option<&str>,
    ) -> Result<()> {
        let Some(cluster) = &self.catalogue_cluster else {
            self.execute(&format!(
                "CREATE TABLE IF NOT EXISTS {table} ({columns}) ENGINE = {}({}) ORDER BY {order} SETTINGS allow_nullable_key = 1, {SINGLE_WRITE_SETTINGS}",
                engine.name(false), engine.version()?
            ), &[]).await?;
            return Ok(());
        };
        self.validate_catalogue_frontend(table).await?;
        let [local, public] = cluster.create_statements(table, columns, order, engine, identity)?;
        self.execute(&local, &[]).await?;
        self.execute(
            &public,
            &[
                cluster.cluster.clone().into(),
                cluster.database.clone().into(),
                format!("__catalogue_{table}").into(),
                cluster.job_id.clone().into(),
            ],
        )
        .await?;
        Ok(())
    }

    async fn validate_catalogue_frontend(&self, table: &str) -> Result<()> {
        let Some(cluster) = &self.catalogue_cluster else {
            return Ok(());
        };
        let engines = self
            .sync_client
            .query("SELECT engine, engine_full FROM clusterAllReplicas(?, system.tables) WHERE database=? AND name=?")
            .bind(&cluster.cluster)
            .bind(&cluster.database)
            .bind(table)
            .fetch_all::<(String, String)>()
            .await?;
        let expected = format!(
            "Distributed('{}','{}','__catalogue_{table}',",
            cluster.cluster, cluster.database
        );
        if engines.iter().any(|(engine, definition)| {
            engine != "Distributed" || !definition.replace([' ', '`'], "").starts_with(&expected)
        }) {
            return Err(DatabaseError::ConfigError(format!(
                "ClickHouse cluster catalogue {table} already exists with a different layout or route; use a separate database or migrate it before enabling cluster mode"
            )));
        }
        Ok(())
    }

    pub(super) fn catalogue_storage_table(&self, table: &str) -> Result<String> {
        match &self.catalogue_cluster {
            Some(cluster) => Ok(format!("{} {}", ClusterCatalogue::local(table)?, cluster.on_cluster()?)),
            None => identifier(table),
        }
    }

    pub(super) fn catalogue_sorting_table(&self, table: &str) -> String {
        if self.catalogue_cluster.is_some() {
            format!("__catalogue_{table}")
        } else {
            table.into()
        }
    }

    pub(super) fn catalogue_query_table(&self, table: &str) -> Result<String> {
        match &self.catalogue_cluster {
            Some(cluster) => Ok(format!("{}.{}", identifier(&cluster.database)?, identifier(table)?)),
            None => Ok(table.into()),
        }
    }

    pub(super) fn catalogue_delete_statement(
        &self, table: &str, placeholders: &str, facts: Option<CopyFactRange>,
    ) -> Result<String> {
        // 已对账删除的路径一并清理更早事实，避免删去新版本后旧行重新成为 FINAL 的结果。
        let through = facts.map_or_else(String::new, |facts| format!(" AND copy_sequence<={}", facts.last));
        let condition = format!("relative_path IN ({placeholders}){through}");
        match &self.catalogue_cluster {
            Some(_) => Ok(format!(
                "ALTER TABLE {} DELETE WHERE {condition} SETTINGS mutations_sync = 2",
                self.catalogue_storage_table(table)?
            )),
            None => Ok(format!("DELETE FROM {} WHERE {condition}", identifier(table)?)),
        }
    }

    pub(super) async fn drop_catalogue_table(&self, table: &str) -> Result<()> {
        let public = identifier(table)?;
        if let Some(cluster) = &self.catalogue_cluster {
            self.execute(
                &format!("DROP TABLE IF EXISTS {public} {} SYNC", cluster.on_cluster()?),
                &[],
            )
            .await?;
            let local = ClusterCatalogue::local(table)?;
            self.execute(
                &format!("DROP TABLE IF EXISTS {local} {} SYNC", cluster.on_cluster()?),
                &[],
            )
            .await?;
        } else {
            self.execute(&format!("DROP TABLE IF EXISTS {public}"), &[]).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_catalogue_keeper_identity_remains_stable() -> Result<()> {
        let catalogue = ClusterCatalogue {
            cluster: "clickhouse".into(),
            database: "default".into(),
            job_id: "job".into(),
        };
        let [local, _public] = catalogue.create_statements(
            "notifications_test",
            "id String",
            "id",
            CatalogueEngine::MergeTree,
            Some("notifications_notification-test"),
        )?;

        assert!(local.contains(
            "/terrasync/catalogue/default/4c7b0e72e1351333ad1e3559dcd05337654707b0d19b4e2a1bc7da072619f7b6/{shard}"
        ));
        Ok(())
    }
}
