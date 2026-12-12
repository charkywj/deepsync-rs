# E2E 测试

可重复的 E2E 测试由 GitHub Actions 的 `Nightly lab` 工作流和
`tests/lab/` 脚本维护，不再使用本地 Claude skills。

Nightly 包含：

- Local、NFSv3、NFSv4.1、S3 的 4×4 同步矩阵
- 每个方向的 SHA-256、quick integrity 和 full integrity 验证
- 各后端增量同步和本地过滤场景
- 独立的双进程 QUIC E2E
- HDFS HA + Kerberos 单进程/双进程拷贝与 full integrity
- HDFS 缺失配置、无效凭据及错误信息不泄密负例
- 每次运行独立的 ClickHouse 数据库及自动清理

手动执行应通过 GitHub Actions 的 `workflow_dispatch` 触发。实验室拓扑、
必要环境变量、健康检查和清理约束见 `tests/lab/README.md`。

当前 CIFS 指向 DXN 的 `backup-data` 共享，但 runner 到 `10.30.3.0/24`
的路由尚未开通，Nightly 暂以 `TS_SINGLE_DEFER_CIFS=true` 跑 49 格并在
`deferred_profiles` 记录 `cifs_dxn`；路由开通并完成单格验证后再切回 64 格。
