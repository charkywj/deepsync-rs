# Hook 契约

每个 hook 是独立 Python 脚本 `hooks/<name>.py`,由引擎以如下方式调用:

```
python3 hooks/<name>.py --args '<json>'
```

- `--args`:JSON 对象,已完成模板变量解析;注入类 step 的 `trigger` 条件原样并入
  `args["trigger"]`,**由 hook 自行评估触发时机(必须事件触发,禁止 sleep 定时)**。
- 环境变量:`FI_HOOK`、`FI_EVIDENCE_DIR`、`FI_CASE_ID`、`FI_RUN_ID`;另继承全部环境
  (LAB_* 凭据等)。工作目录为用例 `WORK_DIR`。
- 退出码:`0` 通过/成功,非 0 失败;stdout/stderr 由引擎落入对应日志。
- 可选:向 `$FI_EVIDENCE_DIR/measurements.json` 写测量数据(如
  `{"detection_ms": 1234, "recovery_ms": 300, "cancel_ms": null, "injection_target": "...",
  "injection_method": "..."}`),引擎合并进 verdict;缺省字段补 null。
- 清理类 hook(`drop-lab-db`、`teardown-rustfs` 等)必须幂等,且只清理本运行身份自有资源
  (沿用 lab 属主清理约定:清理后复查不存在)。

## 已实现

| hook | 用途 | 支撑用例 |
| --- | --- | --- |
| `process-kill` | 事件触发 SIGKILL:评估 trigger,扫描 /proc 匹配目标进程并强杀,写 measurements | FI_PRC-CSYNC_LOC_LOC-0001 |
| `wait-file` | 等待证书等就绪文件出现(有界超时) | FI_PRC-CSYNC_LOC_LOC-0001 等 |
| `verify-target-bytes` | 校验目标目录与源逐文件 SHA-256 一致 | FI_PRC-CSYNC_LOC_LOC-0001 等 |
| `verify-partial-kill` | 校验强杀证据:staging 阈值、被杀 PID 列表、detection_ms | FI_PRC-CSYNC_LOC_LOC-0001 |
| `netns-netem` | tc 丢包注入/撤销:lo 根 HTB + netem loss 子类 + u32 dport 过滤器(只丢发往目标端口的 UDP);事件触发(目标目录最大文件达阈值)、幂等撤销、拒绝动 foreign qdisc;跨主机/netns 形态未覆盖 | FI_NET-FSYNC_NFS3_LOC-0001 |
| `verify-fault-detection` | 校验 sender 日志命中故障签名且无成功标记(可选对 inject_epoch 做时序预算校验) | FI_NET-FSYNC_NFS3_LOC-0001 |
| `verify-resume-convergence` | 断点续迁收敛式校验:目标目录无 `.deepsync-part` 残留 + round2 sender 日志无 `Error:` 行(权威语义见 remote_process_e2e resume e2e:只保证收敛,不断言前缀复用) | FI_NET-FSYNC_NFS3_LOC-0001 |

## 待实现清单(按 preflight blocker 排序)

| hook | 用途 | 可复用件 |
| --- | --- | --- |
| `lisa-node-stop` / `lisa-node-start` | LiSA 3 节点集群(清单由用例变量提供)随机关停一个节点(`ssh root@<node> poweroff`,下线前采集该节点承载组件清单,记录 `node-selection.json`:stopped+survivors+seed+components)/恢复被关节点并等待 ssh 回线 | 回归指南中的 PVE SSH/qm 通道、`LAB_PVE_SSH_KEY`;恢复通道(PVE/BMC)待确认 |
| `run-deepsync-on-survivor` | 读 `node-selection.json`,存活节点中随机选一,rsync 分发二进制+config,ssh 运行 `deepsync sync` 并收集日志/透传退出码 | `remote_terminal.py`(deepsync-rs tests/lab)的 ssh 执行模式 |
| `verify-ch-cluster-quorum` | 校验一个集群节点已下线且 CH 集群降级仍可写(`system.cluster`/`system.replicas`/keeper 仲裁) | `hdfs_lab_clickhouse.py` 的 HTTP 查询口径 |
| `stage-d1-on-source` | 将 D1 树落地到 lab NFS 源(三节点共同可见),幂等 | `fixtures/d1_tree/build.py` 清单 |
| `pve-guest-stop` / `pve-guest-start` | PVE VM 停机/恢复(真实断电近似) | 回归指南中的 PVE SSH/qm 通道,`LAB_PVE_SSH_KEY` |
| `nfs-fault-rpc` | NFS RPC 级 READ/setattr/remove 故障 | data-mover-rs `tests/lab/nfs_fault_rpc.py`(经 `LAB_DATA_MOVER_ROOT`) |
| `s3-proxy-fault` | S3 CompleteMultipartUpload 等拒绝/断连 | RustFS 容器 + 现有只读代理扩展 |
| `ch-dump` | 导出用例 CH 表为证据 | `scan_resume.rs` 的查询口径 |
| `drop-lab-db` | 删除用例隔离数据库(幂等) | 同上 |
| `run-scan-baseline` / `apply-d2-mutation` | 基线扫描 / D2 变更集落地 | D2 构建器实现后接入 |
| `verify-scan-resume` / `verify-no-dup-events` / `verify-ch-rows` / `verify-ch-incremental-rows` | CH 行、续扫完整性、无重复事件 | `scan_resume.rs` 断言移植 |
| `verify-callback-payload` / `verify-callback-report` | callback 明细与计数口径 | `run-notification-archive-local.py` 断言移植 |
| `verify-remote-target-bytes` / `verify-s3-target-bytes` / `verify-no-orphan-parts` | 远端/S3 目标字节、孤儿 Part(`verify-target-bytes` 已实现) | `assert_dest_matches_src` 思路 + boto3 |
| `verify-identity-stable` / `verify-ch-idempotent` | 身份稳定/幂等 | 各对应用例 notes |
| `teardown-rustfs` | 清理 RustFS 容器与私有数据 | 现有容器夹具模式 |
