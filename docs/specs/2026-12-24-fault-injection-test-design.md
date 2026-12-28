# DeepSync 故障注入与恢复测试设计

关联问题见 [GitHub #220](https://github.com/JayTsu-sh/deepsync-rs/issues/220) 和 [GitHub #190](https://github.com/JayTsu-sh/deepsync-rs/issues/190)。

- 范围:§2.2 用例编码规则为**通用**,适用全部 lab 用例(功能 FT / 故障注入 FI / 性能 PR / 元 MT);
  正常及故障矩阵见 §8。
- 设计日期:2026-12-24
- 输入:附录 A(现状覆盖分析快照,原 `deepsync-fault-injection-analysis.md` 已并入本文档)
- 约束来源:仓库 [项目指令](../../AGENTS.md)(双进程无库、约 3 秒扫描窗口)、[外部依赖故障约束](../external-dependency-failures.md)(「真实故障注入」报告字段)
- 配套 scaffold:[故障测试目录](../../tests/lab/fault-injection/)(用例清单、执行引擎、覆盖报告与数据集构建器)

## 1. 设计目标与硬约束

补齐分析中识别的缺口:真实断电/主机级故障、扫描数据面源端断网、跨协议有向对的故障注入、
以及"用例可被 AI 按关键字选取并自动执行、自动判定、自动留证"。

必须遵守的仓库硬约束:

1. **双进程完全无库**(AGENTS.md):`sync --remote` + `serve` 的双进程用例不得启动或依赖 ClickHouse;
   其故障验收使用 `[database] enabled=false` 配置,任务互斥与检查点走本地文件。
2. **有界恢复预算**(AGENTS.md):源端/ClickHouse 网络故障被识别后,同一次故障最多再恢复约 3 秒;
   重试、分页和并发请求不能重置该窗口。用例的 `budget` 字段必须显式声明检测时限与总预算。
3. **强制报告字段**(故障约束"真实故障注入"节):每个用例证据必须包含注入对象与方式、实际结果、
   检测耗时、识别后恢复/退出耗时、取消耗时及未覆盖项。`verdict.json` 的 `measurements` 按此设计。
4. **错误分类口径**:认证/权限等明确非网络错误不得当作断网重试;瞬态恢复只记日志不增 `error_count`,
   最终未恢复错误才计错并进 callback。校验点必须区分这两类。
5. **回调口径**:最终 callback 首败后最多重试 3 次、载荷身份不变;发送失败原因只记日志不写 CH;
   HTTP 2xx 后清理已交付明细但累计保留数/错误数不减少。`callback-error-count` 校验点按此断言。
6. **清理属主**:只清理当前运行身份自有目录并复查不存在;沿用 lab 跨仓库锁与凭据约定。

## 2. 关键字体系(问题一:原六字段合理吗?如何改进?)

### 2.1 对原字段的评估

原六字段(场景类型、测试目的、前置条件、测试手段、期望结果、数据集)作为人读文档骨架合理,
但不足以支撑 AI 执行与矩阵管理:

| 问题 | 说明 | 改进 |
| --- | --- | --- |
| "场景类型" overloaded | 一个字段压了业务阶段×故障×协议路径三个正交维度,无法回答"断点续扫在 nfs3→nfs40 上覆盖了吗" | 拆成 `phase` / `fault_layer` / `fault_point` / `fault_mode` / `protocol_path` 五个受控词表维度 |
| "测试手段"不可机读 | AI 需要 tool、target、触发时机(事件而非 sleep)、持续时间、是否恢复 | `steps` 结构化:kind/command/trigger/budget |
| "期望结果"是混合体 | 退出码、数据一致性、callback、CH 行混写,无法逐条判定 | `checks` 逐条独立 pass/fail,`verify` 关键字索引 |
| 缺执行要素 | 门禁、资源锁、超时、清理、证据、数据集身份 | `gate` / `preconditions` / `budget` / `cleanup` / `evidence` / `dataset`(SHA 清单) |

### 2.2 受控词表(9 维关键字)

原则:**关键字 = 仓库现有受控词表的子集**。新词必须先扩本文件 §2.2 词表(影响目标矩阵时同步
`coverage.py` 的 `TARGET_GRID`)再进用例,否则覆盖矩阵无法聚合。

| 维度 | 取值 | 来源/说明 |
| --- | --- | --- |
| `phase` | `scan.full` `scan.incremental` `scan.resume` `migrate.full` `migrate.incremental` `migrate.resume` `finalize` `cancel` `takeover` `infra` | 业务阶段;`infra` 为元用例保留值 |
| `fault_layer` | `process` `transport-quic` `storage-rpc` `storage-network` `db-write` `callback-http` `host-power` `none` | 注入层;`none` 用于正常及元用例 |
| `fault_point` | `startup` `mid-round` `post-checkpoint` `in-flight-batch` `pre-commit` `post-commit` `cancel-window` `none` | 注入时机,对应 crates/app 测试函数现有 `startup_*`/`running_*`/`batch_*` 命名(plan_tests/request_tests/cancellation_tests) |
| `fault_mode` | `kill` `disconnect` `stall` `loss` `reject` `flash` `corrupt` `delay` `reset` `recover` `poweroff` `none` | 复用现有 flash/lost/disconnect/stall/reject;`poweroff` 为 host 层扩展 |
| `protocol_path` | `local` `nfs3` `nfs40` `nfs41` `cifs_fas2750` `s3_standard` `s3_dxn` `hdfs`(有向对 `A->B`,`*` 表不限) | 即 `run-single-process-matrix.sh` 的 profiles 词表 |
| `ch_deployment` | `single` `cluster-2x2` `cluster-3node` `none` | `none` 用于双进程无库用例(硬约束 1);`cluster-3node` 为 LiSA 3 节点集群,节点清单由用例变量提供(当前 lab:10.131.5.2/3/4) |
| `verify` | `exit` `report-stats` `callback-payload` `callback-error-count` `ch-rows` `target-bytes` `no-dup-events` `no-skips` `resume-completeness` `identity-stable` `idempotent` `dataset-identity` `interruption` | 逐条校验点索引 |
| `gate` | `ci` `nightly` `release` `manual` | 执行门禁;`manual` 含 PVE 等需人工授权的操作 |
| `dataset` | `D1` `D2` `D3` `D4` `D5` `D6` | 夹具 ID,见 §5 |

#### 用例编码规则(通用,适用全部 lab 用例)

三段定长文法,任何用例**恰好**三个连字符段:

```
<TYPE>_<FAMILY>-<FEATURE>[_<SRC>[_<DST>][_<EXTRA>]]-<SEQ>
```

| 段 | 回答的问题 | 受控词表 |
| --- | --- | --- |
| `TYPE_FAMILY` | 什么性质、注入哪族故障/什么变体? | **类型码**:`FT`=功能 E2E(happy-path,不注入故障);`FI`=故障注入 E2E;`PR`=性能;`MT`=元用例(引擎/夹具自检),后接 `_` + **族/变体码**。`FI` 族码与 `fault_layer` 一一对应:`PRC`(process)`QUC`(transport-quic)`RPC`(storage-rpc)`NET`(storage-network)`DBW`(db-write)`CBH`(callback-http)`PWR`(host-power);`FT` 变体码:`STD`(基线);`PR`:`LOAD`/`LAT`;`MT`:`DSET`/`ENG` |
| `FEATURE` | 测哪块功能、什么协议、附带什么能力? | 功能码 + `_` + 协议码 + 可选附加功能码。**功能码**:`FSCAN`全量扫描 `ISCAN`增量扫描 `CSCAN`断点续扫 `FSYNC`全量迁移 `ISYNC`增量迁移 `CSYNC`断点续迁 `CAN`取消;元用例不绑定功能块,功能段用 `ANY`。**协议码**(扫描只带源,迁移带源_目标):`LOC` `NFS3` `NFS40` `NFS41` `CIFS` `S3`(=`s3_standard` 标准对象存储) `S3D`(=`s3_dxn` DXN 版本化对象存储) `HDFS` `ANY`(不限/无协议)。**附加功能码**(可选后缀,标注被测的特定能力窗口):`ACL`(权限/身份语义) `QOS`(限速窗口);新码先扩本表 |
| `SEQ` | 组内序号 | 四位,自 0001 起,仅在 (TYPE_FAMILY, FEATURE) 组内唯一 |

示例读法:`FI_PWR-FSYNC_NFS3_LOC-0001` = 故障注入·断电·全量迁移(nfs3→local)·0001;
`FT_STD-CSYNC_S3_NFS3_QOS-0001` = 功能·基线·断点续迁(s3→nfs3)·限速窗口·0001。

约定与依据:

- **FT 与 FI 都是 E2E 层级**(真实二进制 + 真实协议 + 真实存储,lab 执行),第一段区分的是
  "是否注入故障"而非测试层级;若未来出现集成/单元层用例,层级由测试框架承载,不再进 ID。
- 结构即业界通行的「类型-特性-序号」式测试编号(ISO/IEC/IEEE 29119 测试文档化实践中
  test case identifier 的常见形态),一眼读:性质+故障族 → 功能+协议 → 序号。
- **ID 中的协议是可读性提示,关键字仍是权威**:`protocol_path`/`phase`/`fault_layer` 等九维
  词表用于 coverage 聚合;用例泛化到多协议时 FEATURE 段用 `ANY`,注入时机、数据集、门禁等
  细节一律由关键字承载,不进 ID;finalize/takeover 等阶段故障用例按其所依附的功能块取码
  (如迁移中途接管 → `FI_PRC-CSYNC_*`),不单独立功能码。
- 同故障族不同目标/阶段不另立族码:如 `FI_PWR` 同时覆盖源端主机断电与被测集群节点下线
  (FI_PWR-FSCAN_NFS3-0001 vs FI_PWR-FSYNC_NFS3_LOC-0001),区分度由 `ch_deployment`/`phase` 承载。
- 环境变量名(如 `FI_NET_002_PORT_R1/R2`)沿用最初 ID 拼写不改,避免 runner workflow env
  注入变更;新用例的环境变量直接按新 ID 命名。

正常用例示例(待从 `run-e2e.sh` / single-process-matrix 的 snake_case 门名迁移):
`FT_STD-FSYNC_NFS3_NFS40-0001`(全量迁移基线)、`FT_STD-ISCAN_NFS3-0001`(增量扫描)、
`FT_STD-CSYNC_S3_NFS3_QOS-0001`(限速下断点续迁)、`FT_STD-FSYNC_NFS41_LOC_ACL-0001`(带 ACL 语义的全量迁移)。

#### budget 字段(用例时间预算)

每个用例必须显式声明 `budget`,格式 `{"detect": "30s", "scan_recovery_window": "3s", "total": "600s"}`:

| 键 | 含义 | 消费方 |
| --- | --- | --- |
| `total` | 用例总时限。引擎据此算 deadline,steps/checks 共享;进程等待、hook 和命令检查均取单项与剩余时间的较小值。到期停止调度，终止并回收未退出的进程组，回收与环境恢复单独计时 | `run-fault-case.py` 引擎(硬超时) |
| `detect` | 从注入到首次识别故障的时限，单独记录识别到恢复或停止的耗时 | `verify-fault-detection` hook 时序断言，`expect-exit.within` 仅约束进程等待 |
| `scan_recovery_window` | AGENTS.md「识别后最多再恢复约 3 秒」窗口,重试/分页/并发不得重置该窗口 | 恢复类校验 |

设计意图:故障注入用例不能只判最终结果,`detection_ms`/`recovery_ms`/`cancel_ms` 会缺省补进
`verdict.json` 的 `measurements`,budget 即这些测量项的上限声明(同 Litmus/Chaos Mesh 的
experiment timeout、Jepsen 的有界检测断言)。

### 2.3 保留字段(人读)

`title`(测试目的)、`preconditions`(前置条件)、`cleanup`(清理)保留为自然语言/
结构化混合字段,供人与 AI 阅读;机器判定一律走 `steps`/`checks`。`budget` 名义上是保留字段,
但 `total`/`detect` 由引擎与校验 hook 机检(定义见 §2.2「budget 字段」)。

## 3. 用例 schema(manifest JSON)

以仓库中的完整实例 [scan-fault.json](../../tests/lab/fault-injection/manifest/scan-fault.json) 为准。断电后保留 CH 和 checkpoint 快照，恢复并等待 NFS ready 后执行 resume。cleanup 独立预留 1200 秒，重复上电必须幂等。恢复失败判失败。声明的 verify 必须关联 check 或退出码步骤。

本地引擎 step/check 的 `kind=hook` 委托 `hooks/<name>.py`(契约见 scaffold README);hook 缺失时 preflight
明确报 blocker,`--run` 拒绝执行(exit 2 = blocked)。模板变量:`${ENGINE_DIR}` `${EVIDENCE_DIR}`
`${RUN_ID}` `${CASE_ID}` `${DATASET_DIR}` `${DEEPSYNC_BIN}` 及环境变量,可 `--var` 覆盖;
未解析变量在 preflight 即报错。

## 4. 组织与管理(问题二)

**用例是数据,引擎是执行器,AI 按关键字查询执行。**

```
tests/lab/fault-injection/
  manifest/                 # 用例清单(scan-fault / migrate-fault / cluster-fault / smoke),JSON 零依赖
  run-fault-case.py         # 引擎:--list/--describe/--dry-run/--run
  coverage.py               # phase×fault_layer、phase×protocol_path 矩阵 + 缺口
  hooks/                    # 注入与校验钩子(每个独立脚本,缺失即 preflight blocker)
  fixtures/                 # 数据集构建器(幂等 + SHA-256 清单)
  evidence/<run-id>/<case-id>/   # workload*.log / inject.log / plan.json / verdict.json / dataset/
```

引擎生命周期:`preflight → 持锁(flock) → workdir/数据集 → steps → checks → finally 清理及健康检查 → 合并清理结果 → verdict.json`。

- **AI 执行契约**:`--describe` 输出用例 JSON;`--dry-run` 输出执行计划(含 blocker 标注);
  `--run` 结束产出机器可读 `verdict.json`(逐 step/check pass/fail、耗时、`measurements`、
  `uncovered`)。退出码:`0` 通过、`1` 失败、`2` 被阻塞。
- **触发规则**:注入一律事件触发(如 `ch-observed-window`:观测行数进入 30%–90% 窗口),
  禁止 sleep 定时,避免 flaky;窗口轮询由 hook 实现,引擎只声明 trigger。
- **锁与凭据**:默认锁 `<engine>/evidence/.lock`;接入真实 lab 时设 `FI_LOCK_FILE=/tmp/terrasync-lab-tests.lock`
  复用跨仓库锁,凭据沿用 `tests/lab/common.sh` 约定。
- **复用现有件**:有界执行思想来自 `run-single-matrix-operation.py`(`start_new_session` 进程组 + `killpg` + 超时);
  Rust ignored 用例仍由 `rust_cases.py` 按名解析,manifest 只登记关键字与入口;
  证据与门禁清单仿 `evidence-matrix.json`/`single-matrix-evidence.py` 模式。
- **覆盖管理**:`coverage.py` 输出矩阵与缺口(对照内置 `TARGET_GRID`),`--json` 机读、`--strict`
  有缺口即非零退出(可进 CI 非阻塞张贴)。缺口即新增用例 backlog。
- **门禁映射**:`ci` = 无 lab 依赖(如数据集身份、纯本地进程故障);`nightly` = 需 lab 锁与存储;
  `release` = 认证子集,进 `required_gates` 式清单;`manual` = 需人工授权(PVE 停机等)。

## 5. 数据集设计

| ID | 内容 | 用途 | 构建 |
| --- | --- | --- | --- |
| `D1` | 固定树 1000 条目 = 30 目录 + 970 文件(20 目录×27 文件、10 目录×26 文件、170 根文件);内容按相对路径 SHA-256 扩展生成(跨机器确定);`manifest.json` 记录全部 size/sha256 | 扫描全量/续扫、断电恢复对账基准 | `fixtures/d1_tree/build.py`(幂等:`build`/`verify`/`count`) |
| `D2` | 在 D1 完成基线后的变更集:新增、修改、删除、改名、同尺寸覆写、(S3)版本槽变化 | 增量扫描/增量迁移 | [smb_tree.py](../../tests/lab/fault-injection/fixtures/smb_tree.py) 已实现文件树五类变更，S3 版本槽仍待实现 |
| `D3` | 6MiB 大文件 + 小文件混合,配合 `--qos 64KiB/s --block-size 64KiB` | 断点续迁的中断窗口(防"其实已传完"假阳性,手法同 `test_remote_process_e2e_resume_after_sender_kill`) | `fixtures/d3_window/build.py`(已实现,幂等:`build`/`verify`/`count`) |
| `D6` | 空文件、空目录、含空格及中文的 12 层深路径、8 MiB 确定性文件，续迁时使用 96 MiB 以越过 64 MiB 检查点门槛 | 全部 SMB 用例叠加到基础树 | fixtures/smb_tree.py |
| `D5` | 64 MiB 确定性文件，分片 8 MiB | S3 multipart | fixtures/d5.py |
| `D4` | 高基数目录树(可选,性能门禁) | 性能/规模回归 | 复用 `SCAN_PERF_*` 预置约定 |

规则:全部幂等构建;AI 执行前校验 manifest SHA,不符即重建或失败;数据集目录只含被测内容,
清单写在树外,避免污染条目计数。

## 6. 协议覆盖策略(问题三)

### 6.1 有向对选择:不做 8×8 全积

全积 64 对跑故障不现实。happy-path 保持现有全矩阵(`run-e2e.sh` 已有 Local/NFSv3/NFSv4.1/S3 的
4×4 与单进程 8-profile 矩阵);**故障注入只打代表性有向对**,按语义类组织:

| 语义类 | 有向对 | 故障钩子 | 钩子现状 |
| --- | --- | --- | --- |
| 身份/语义变化 | `nfs3->nfs40`、`nfs40->nfs3`、`cifs->nfs41` | `nfs_fault_rpc.py`(data-mover-rs,经 `LAB_DATA_MOVER_ROOT` 复用;READ/setattr/remove 注入) | 已有,需扩 delay/reset |
| POSIX↔对象 | `s3_standard->nfs40`、`nfs40->s3_dxn`、`cifs->s3_standard` | RustFS 容器 + HTTP 代理(reset/503/节流/延迟) | 读代理已有,故障模式待扩 |
| 版本语义 | `s3_dxn->s3_standard` 及反向 | 同上 + 版本槽夹具 | 夹具已有 |
| 大数据/Kerberos | `hdfs->s3_standard`、`s3->hdfs` | `hdfs-client-fault-proxy.py`(NN/DN stall/block) | 已有 |
| 基线 | `local->X`、`X->local` | 进程 kill / netem | 已有 |
| CIFS 源端 | `cifs_fas2750->*` | **无用户态代理** → netns+netem 打 445 端口近似,或立项 SMB 故障代理 | 缺口,用例中显式标注 |

### 6.2 与双进程约束的组合

`protocol_path` 含传输层故障(`transport-quic`)或双进程迁移用例时,`ch_deployment` 必须为 `none`
(AGENTS.md 硬约束)。需要 CH 校验的协议对故障用例一律走单进程形态(`ch_deployment=single|cluster-2x2|cluster-3node`)。

### 6.3 覆盖度量

coverage.py 从同一清单统计设计覆盖。正常用例单列在 normal_cases，故障协议矩阵不计入正常用例。已有 run-e2e.sh 与 single-process-matrix 的其他正常场景不计入这 165 个编号。运行通过情况另查 verdict.json。

## 7. 原有九个用例（SMB 与 LiSA 扩展见 §8）

### FI_PWR-FSCAN_NFS3-0001|存储服务器真实断电,全量扫描恢复(manifest: scan-fault)

- 场景类型:`phase=scan.full`,`fault_layer=host-power`,`fault_point=mid-round`,`fault_mode=poweroff`,
  `protocol_path=nfs3->local`,`ch_deployment=single`,`gate=nightly`
- 测试目的:NFS 源所在 VM(PVE 管理)被真实断电后,扫描有界退出、checkpoint 不虚进;
  上电后 `--resume` 无跳过、无重复事件、累计计数与 CH 一致。
- 前置条件:lab 锁;`LAB_PVE_SSH_KEY` 授权 VM;D1 已建并校验;CH single;`lab-fault-injection` 构建。
- 测试手段:启动扫描 → 事件触发(CH 观测行进入 30%–90% 窗口)→ `qm stop <vm>` → 观察有界退出
  (非零、不 hang)→ 记录 CH 行与 checkpoint → `qm start <vm>` 待 NFS ready → `scan --resume`。
- 期望结果:断电期间非零退出。注入至识别 ≤ 30 秒，识别至恢复或停止 ≤ 3 秒。
  退出后、续扫前保存独立快照，核对未触发删除检测、已提交代次与故障前相同、checkpoint ≤ 实际持久行数。恢复后
  `observed_entries == D1 清单数`、路径集合相等、`scan_state=1`、无重复事件;
  callback 错误明细含 NFS 超时类原因且 `error_count` 与报告一致;识别后恢复 ≤ 3s 窗口约束。
- 数据集:D1。
- 校验点:`exit` `ch-rows` `no-skips` `no-dup-events` `resume-completeness` `callback-error-count` `interruption`。

### FI_PWR-FSYNC_NFS3_LOC-0001|LiSA 3 节点集群随机关停一个节点,存活节点运行全量迁移(manifest: cluster-fault)

- 场景类型:`phase=migrate.full`,`fault_layer=host-power`,`fault_point=startup`,`fault_mode=poweroff`,
  `protocol_path=nfs3->local`,`ch_deployment=cluster-3node`,`gate=nightly`
- 测试目的:LiSA 3 节点集群(隔离环境 LAB_ISOLATED_NODES)随机关停一个节点后,
  在剩余两个存活节点中任一节点上运行 deepsync 单进程全量迁移仍能成功:CH 集群在降级(缺一个节点)
  状态下持续可写,行数与数据集一致、无重复事件,目标端逐文件 SHA-256 与源一致。
- 前置条件:lab 锁;3 节点集群健康;执行 runner 不在三节点之上(否则被关节点随机命中 runner 时用例不可执行);
  `LAB_LISA_CLICKHOUSE_DSN` 为三节点可达的集群入口
  (VIP/负载均衡,非单节点 IP);NFS 源三节点共同可见;关机/恢复通道(PVE/BMC)授权。
- 测试手段:D1 落地 NFS 源 → `lisa-node-stop` hook 随机选一节点 `ssh poweroff`(先故障后起任务,
  故 `fault_point=startup`)→ `verify-ch-cluster-quorum` 确认节点已下线且集群降级可写 →
  `run-deepsync-on-survivor` hook 在存活两节点中随机选一,分发二进制+配置,ssh 运行
  `sync` 并透传退出码 → `lisa-node-start` 恢复被关节点。随机选择记录于
  `evidence/node-selection.json` 与 measurements(`injection_target`/`injection_method`)。
- 期望结果:迁移退出码为 0;CH `fi_pwr_fsync_0001` 库行数与 D1 清单一致、无重复事件;执行节点目标目录
  逐文件 SHA-256 与源一致;被关节点恢复后集群回到健康态(cleanup 复查)。
- 归因声明:整机下线的失败可能来自 CH 副本/keeper/Galera/Kafka 任一组件,`lisa-node-stop` hook 必须在
  measurements 记录被关节点上承载的组件清单(部署拓扑快照),否则失败无法归因到 deepsync;
  本用例验证的是**产品级降级可用性**,与组件级 CH 写故障(`db-write` 族)用例分属两个层次。
- 数据集:D1。校验点:`exit` `ch-rows` `target-bytes` `no-dup-events` `dataset-identity`。
- 未覆盖:迁移进行中关节点(mid-round 变体)、双进程形态(无库硬约束不适用)、恢复后
  ReplacingMergeTree 未 merge 期间的读侧去重。

### FI_NET-FSCAN_NFS3-0001|全量扫描中源端网络分区,有界退出与恢复(manifest: scan-fault)

- 场景类型:`phase=scan.full`,`fault_layer=storage-network`,`fault_point=mid-round`,`fault_mode=loss`,
  `protocol_path=nfs3->local`,`ch_deployment=single`,`gate=nightly`
- 测试目的:扫描数据面(源存储)静默丢包/断网时,检测有界、不 hang、不误报完成;
  恢复后续扫一致。补"扫描数据面无源端断网注入"缺口(现状仅 HDFS 有客户端代理)。
- 前置条件:lab 锁;NFS 挂载可用;`tc`/`iptables` 权限(netns 内);D1;CH single。
- 测试手段:启动扫描 → netns 内 `tc netem loss 100%`(或 DROP)注入源路径 → 观察检测与退出 →
  30s 后撤销 → `--resume` 完成。
- 期望结果:丢包被识别并在预算内退出;不产生"扫描完成"终态;恢复后续扫 `observed_entries` 与
  D1 一致;错误分类为网络类,认证/权限类错误不得混入。
- 数据集:D1。校验点:`exit` `ch-rows` `resume-completeness`。

### FI_RPC-ISCAN_NFS3-0001|增量扫描中 NFS 源端 RPC 故障,瞬态/永久分类(manifest: scan-fault)

- 场景类型:`phase=scan.incremental`,`fault_layer=storage-rpc`,`fault_point=mid-round`,
  `fault_mode=[reset, delay]`,`protocol_path=nfs3->local`,`ch_deployment=single`,`gate=nightly`
- 测试目的:READ 级 RST/延迟注入下,瞬态故障重试恢复(只记日志、不增 `error_count`),
  永久故障准确计错并进 callback;增量事件不丢不重。
- 前置条件:D1 基线全量扫描已完成;`nfs_fault_rpc.py` 可用(`LAB_DATA_MOVER_ROOT`);CH single。
- 测试手段:基线全量 → 构造 D2 变更 → 启动增量扫描 → 对源挂载 READ 注入 RST(永久)或 2× 延迟
  (瞬态)→ 恢复 → 核对。
- 期望结果:瞬态轮次成功且 `error_count` 不增;永久轮次 callback 带 entry 路径与原因、计数一致;
  CH incremental 行与变更集一致;无重复事件。
- 数据集:D1+D2。校验点:`exit` `ch-rows` `callback-payload` `callback-error-count` `no-dup-events`。

### FI_NET-FSYNC_LOC_LOC-0001|双进程迁移中网络分区,断点续迁(manifest: migrate-fault)

- 场景类型:`phase=migrate.full`,`fault_layer=storage-network`,`fault_point=mid-round`,
  `fault_mode=loss`,`protocol_path=local->local`,`ch_deployment=none`
  (双进程无库),`gate=nightly`
- 测试目的:QUIC 传输路径分区后 Sender 有界非零退出(不 hang)且日志故障信息准确;分区恢复后
  `--resume` 重跑收敛到与源完全一致,目标无续迁残留。
- 前置条件:D3 数据集;双方二进制启用 `lab-fault-injection`;`tc` 权限(lo 丢包机制,root);不启动任何数据库。
- 测试手段:Receiver `serve` → Sender `sync --remote --resume --qos 64KiB/s --block-size 64KiB` →
  `netns-netem` hook 事件触发(dest 最大文件 ≥ 源最大文件 40%)注入 lo HTB+netem loss 100%
  (u32 dport 过滤,只丢发往测试端口的 UDP)hold 30s 至 sender 进程消失 → 撤销 → 重启 Receiver
  (新端口/证书)→ Sender `--resume` 重跑(不限速)。
- 期望结果:分区期间 Sender 有界非零退出且日志命中故障签名(`verify-fault-detection`);resume 后
  dest 与 src 逐文件 SHA-256 一致(`verify-target-bytes`),无 `.deepsync-part` 残留、round2 日志
  无错误(`verify-resume-convergence`)。
- 数据集:D3。校验点:`exit` `target-bytes` `resume-completeness` `callback-payload`。
- 历史状态（仅验证退出与收敛，未含 HTTP 验收）。run `20261225T031517Z-3066213`:触发点 staging=2518431/6291456 字节
  (40% 阈值),sender hold 30.1s 消失后非零退出,日志命中 `QUIC connection closed` 签名;resume 后
  6 文件/6293632 字节收敛、无残留。证据目录
  `deepsync-fault-injection-design/tests/lab/fault-injection/evidence/20261225T031517Z-3066213/FI_NET-FSYNC_NFS3_LOC-0001/`。
- 语义更正(重要):官方 resume e2e(`remote_process_e2e.rs`)只断言"中断后重跑最终与源一致"
  (收敛),不断言 round2 传输字节;实测 round1 被杀时无文件完成提交,round2 全量重传仍收敛。
  **字节级前缀复用不是产品保证**,`resume-completeness` 为收敛式校验(无残留 + round2 无错误),
  不做字节数断言。
- 形态声明:已验证为本地目录源(D3)→ 本地目标的 QUIC 分区(lo 机制,任何 root+tc 机器可跑);
  `nfs3->local` 为目标部署形态,源切换为 NFS 挂载(`10.10.1.12:/srv/nfs/v3`)是 runner 挂接步骤;
  跨主机分区、静默丢包未覆盖(manifest `uncovered` 已声明)。

### FI_RPC-ISYNC_NFS3_NFS40-0001|nfs3→nfs40 增量迁移,源端 RPC 故障的身份与计数(manifest: migrate-fault)

- 场景类型:`phase=migrate.incremental`,`fault_layer=storage-rpc`,`fault_point=mid-round`,
  `fault_mode=[reset, delay]`,`protocol_path=nfs3->nfs40`,`ch_deployment=single`,`gate=nightly`
- 测试目的:跨 NFS 版本迁移时源端 READ 故障的错误分类、重试计数、callback 明细与 CH 状态准确;
  AUTH_SYS→uid/gid 身份语义不因故障注入被破坏。
- 前置条件:D1 基线 + D2 变更;nfs3 与 nfs40 两端可用;`nfs_fault_rpc.py`;CH single。
- 测试手段:全量基线 → 增量轮注入源端 READ RST/延迟 → 恢复 → 增量完成 → 独立客户端核内容。
- 期望结果:瞬态恢复只记日志;永久故障进 callback 带路径+原因;CH base/incremental 行与目标字节一致;
  目标端身份/元数据保持(`identity-stable`)。
- 数据集:D1+D2。校验点:`callback-payload` `callback-error-count` `ch-rows` `target-bytes` `identity-stable`。

### FI_NET-FSYNC_CIFS_S3-0001|cifs→s3 全量迁移,目标端 multipart 故障(manifest: migrate-fault)

- 场景类型:`phase=migrate.full`,`fault_layer=storage-network`(目标代理),`fault_point=mid-round`,
  `fault_mode=reject`,`protocol_path=cifs_fas2750->s3_standard`,`ch_deployment=single`,
  `gate=nightly`
- 测试目的:CIFS 源迁往 S3 目标时,`CompleteMultipartUpload` 阶段 503 不留孤儿 Part,
  重试幂等,错误计数与 callback 准确。
- 前置条件:RustFS 容器(RustFS 镜像已缓存);CIFS 共享凭据;S3 代理钩子。
- 测试手段:预置 D5（64 MiB 文件，8 MiB 分片），先布置代理再启动迁移 → 确认 CompleteMultipartUpload 实际命中 503 至少一次 → 撤销 → 完成 → 按本轮独占前缀不使用 Delimiter 分页执行 `ListMultipartUploads` 直到最后一页，若有未展开的 CommonPrefixes 则验收失败。发现未完成的上传即失败，逐个上传 ID 用 `ListParts` 辅助定位。
- 期望结果:无孤儿 Part;重试成功或准确计错;CH 终报落库;`idempotent`(重跑不重复计数)。
- 数据集:D5。校验点:`target-bytes` `idempotent` `callback-error-count` `ch-rows`。
- 备注:CIFS **源端**故障无用户态代理,本用例只覆盖目标端;源端以 netem 打 445 近似或用例显式
  标注未覆盖(`uncovered`)。

### FI_PRC-CSYNC_LOC_LOC-0001|双进程迁移中途强杀双方,断点续迁收敛(本地 QUIC,无库)(manifest: migrate-fault)

- 场景类型:`phase=migrate.resume`,`fault_layer=process`,`fault_point=mid-round`,`fault_mode=kill`,
  `protocol_path=local->local`,`ch_deployment=none`(双进程无库),`gate=nightly`
- 测试目的:传输中途双方进程被 SIGKILL 后,目标端不留半文件(原子 rename + hash 校验兜底);
  重启后 `--resume` 最终收敛，不要求复用前缀。
- 前置条件:`python3`、`DEEPSYNC_BIN`(启用 `lab-fault-injection`);无数据库、无 lab 凭据,任何机器可跑。
- 测试手段:第 1 轮 Receiver `serve` + Sender `sync --remote --qos 64KiB/s --block-size 64KiB`
  传 6MiB 大文件;`process-kill` hook 轮询 /proc 观测目标端 `.deepsync-part` staging 文件,
  写入 ≥2MiB 时 SIGKILL 双方(事件触发,非 sleep 定时);第 2 轮重启双方并 `--resume`。
- 期望结果:kill 证据含触发阈值、双 PID 与 `detection_ms`;resume 后目标与源全量一致
  (6 文件 / 6293632 字节);D3 独立校验通过;无残留半文件。
- 数据集:D3(1×6MiB 大文件 + 5 小文件)。校验点:`exit` `target-bytes` `resume-completeness` `callback-payload`。
- 历史状态（仅验证退出与收敛，未含 HTTP 验收）。run `20261224T094426Z-2976232`:staging 达 2106777/6291456 字节时
  强杀(双 PID 记录在案),resume 后全量收敛;证据目录
  `deepsync-fault-injection-design/tests/lab/fault-injection/evidence/20261224T094426Z-2976232/FI_PRC-CSYNC_LOC_LOC-0001/`。
  注意:该路径只覆盖本地 QUIC 双进程形态;跨机/跨协议路径的 process 类故障仍属缺口。

### MT_DSET-ANY-0001|数据集身份与引擎自检(manifest: smoke)

- 场景类型:`phase=infra`,`fault_layer=none`,`gate=nightly`(无 lab 依赖,任何机器可跑)
- 测试目的:验证 manifest 体系、D1 构建器幂等性与 SHA 清单、引擎 steps/checks/verdict 链路。
- 手段/期望:D1 构建 → `verify` 通过 → `count` 输出 `entries=1000 dirs=30 files=970`;verdict 全绿。

## 8. Nightly 用例与覆盖缺口（2026-12-28）

[SMB 与 LiSA 清单](../../tests/lab/fault-injection/manifest/smb-lisa.json) 包含 156 个独立编号，均有 title、gate、keywords、preconditions、dataset、budget、steps、checks、cleanup。顶层 dataset 指基础树，keywords.dataset 列出所有叠加夹具。正常用例使用 FT_STD，故障用例使用 FI。扫描与迁移均使用产品内置 smb-rs，协议配置标记为 cifs_fas2750，实际驱动必须核对客户端身份。

| 编号示例 | 场景 | 数据集 |
| --- | --- | --- |
| FT_STD-FSCAN_CIFS-0001 | 全量扫描正常完成 | D1+D6 |
| FI_NET-ISCAN_CIFS-0001 | 增量扫描中断业务网 | D1+D2+D6 |
| FI_NET-CSCAN_CIFS-0002 | 断点续扫中断管理网 | D1+D6 |
| FI_PWR-FSYNC_CIFS_LOC-0002 | 节点 0 作为执行节点中途断电 | D1+D6 |
| FI_PWR-ISYNC_CIFS_LOC-0010 | 增量迁移整集群断电重启 | D1+D2+D6 |
| FI_RPC-CSYNC_LOC_CIFS-0005 | 断点续迁目标发布改名被拒 | D3+D6 |

单节点组序号为节点索引 × 3 加角色偏移，启动前、执行节点和非执行节点分别为 1、2、3。同组整集群用 0010，只有整集群的协议组从 0001 开始。driver 类型步骤和检查由隔离驱动执行，验收器核对返回的运行证据。完整用例查看与单例执行命令见 [运行说明](../../tests/lab/fault-injection/README.md)。

本分支的 [Nightly 工作流](../../.github/workflows/nightly.yml) 已登记下述用例，实际运行依赖隔离环境，入口见 [nightly.py](../../tests/lab/fault-injection/nightly.py)，驱动协议及验收见 [README](../../tests/lab/fault-injection/README.md)。历史 evidence 路径保留原 ID。

| 每个功能 | 正常 | 业务网 | 管理网 | 单节点硬断电 | 全集群硬断电后重跑 | SMB 专项 |
|---|---|---|---|---|---|---|
| 全量、增量、续扫（各） | 1 | 1 | 1 | 3 节点 × 3 角色 | 1 | 3 |
| 全量、增量、续迁（各） | 3 | 3 | 3 | 3 节点 × 3 角色 | 3 | 15 |

156 个组合均要求独立核对 callback 错误路径和原因、累计计数、CH 终报和明细。执行节点或整集群断电时，外部观察者保存中断轮作业 ID、执行 ID、进度、退出及快照时间。恢复轮沿用作业 ID，执行 ID 必须更新，启动时间晚于快照，独立核对恢复轮终报。启动前下电和未中断的存活节点不要求虚构中断记录。双进程不接 CH。原 9 个用例各自按 checks 验收，不推断全部具备三项校验。

双进程用例由本机 HTTP 服务独立采集两个 Sender 的 POST，按 job_id 区分轮次。分区轮要求终报、一次任务错误及对应的 QUIC 诊断。强杀轮以外部 PID 证据为准，进程被杀前不应已有终报。两种恢复轮均须收到带身份的完整终报，任务错误与条目错误均为零。全程不连接数据库。

### 8.1 证据完整性

- 全量和增量扫描故障均按各自 manifest 的检测与恢复预算校验，缺少时序证据即失败。两个执行 ID 必须非空。未读到代次时，须分别确认故障前及快照时确无已提交代次。
- 整集群下电要求三个节点的带外断电区间有共同交集，最后一个节点上电后再启动任务。单节点核对实际执行节点和角色，降级写入探针必须在下电期间成功。恢复后逐节点核对副本健康，缺失即停止后续破坏性测试。
- 双进程按每个作业的轮次、尝试身份和序号核验回调，完全相同的重投去重。分区轮每批终报均须有一个任务错误、零条目错误，且只有一个独立的 QUIC 错误事件。含待交付诊断的中间终报不能替代最后一批完整终报。
- 对每个尚未退出的进程组独立终止和回收。单组失败记入结果，继续清理其余进程。

## 9. 未测项与风险

已接入调度的用例不等同实测通过。需要部署隔离 runner 和 LISA_FI_DRIVER，缺少驱动的场景阻塞。禁止直接使用共享 VM 和共享集群。历史本地强杀及丢包记录只证明最终收敛。真实 NFS3 源 QUIC 分区、SMB 协商与签名策略、整集群恢复均无实测证据。

## 附录 A:现状覆盖分析快照(2026-12-24,HEAD 468da03)

> 历史调研快照,为 §1/§6/§7 用例选型的证据基线。不随仓库演进更新;行号与结论失效时,以仓库现状重新调研为准。


- 分析对象:`/home/github/deepsync-rs`(分支 `test/fork-nightly-lab`,HEAD `468da03`)
- 分析问题:
  1. 全量扫描、增量扫描、断点续扫、全量迁移、增量迁移、断点续迁六个场景是否有断网/断电故障注入测试;
  2. 测试是否校验 callback 中的错误信息是否准确;
  3. 是否校验错误计数是否准确;
  4. 是否校验写入 ClickHouse 的结果。

### 总体结论

六个场景都有故障注入测试,三项校验(callback 错误信息、错误计数、CH 写入结果)都有;
但故障粒度是**进程级/协议级**,没有真正的机器断电,也没有 tc/iptables/netem 的网络层断网注入。
仓库自己在 `tests/scenarios/migration-generations.md:15` 明确承认:

> 没有模拟任意时刻断电,也未覆盖所有取消点、跨主机部署、真实 NFS 稳定身份及所有 CLI/Web 组合。

### 故障注入手段(三类)

| 类别 | 手段 | 位置 |
| --- | --- | --- |
| 进程级 | `kill -9`(SIGKILL)与 `kill -INT` 中断扫描/同步进程,模拟 Pod 丢失、异常退出 | `crates/app/tests/scan_resume.rs`、`tests/remote_process_e2e.rs` |
| 协议/服务级 | QUIC 中继断连;HTTP callback 断连/卡死/拒绝(`/disconnect`、`/stall`、`/reject_prepare` 等);ClickHouse 代理注入(`batch_lost`、`compare_disconnect`、`state_read_flash` 等);HDFS 客户端代理(NameNode/DataNode 转发故障) | `tests/remote_process_e2e/mirror_faults.rs`、`tests/lab/run-notification-archive-local.py`、`tests/lab/hdfs-client-fault-proxy.py` |
| 内置 lab 开关 | `lab-fault-injection` feature + 环境变量 `DEEPSYNC_LAB_SCAN_FAIL_AFTER_EVENTS`、`DEEPSYNC_LAB_SCAN_PAUSE_AFTER_CHECKPOINT_MS`、`DEEPSYNC_LAB_SCAN_STOP_AFTER_CHECKPOINT`、`DEEPSYNC_LAB_SCAN_FAIL_AFTER_FINALIZING` 等 | `crates/app/src/scan/`、`crates/db/src/` |

### 六个场景的覆盖位置

| 场景 | 故障注入测试 | 位置 |
| --- | --- | --- |
| 全量扫描 | checkpoint 后 SIGKILL/SIGINT 中断;无序模式中断后不得发布可恢复游标;完成后 Pod 丢失复用封存元数据 | `crates/app/tests/scan_resume.rs`:`killed_scan_resumes_full_and_incremental_without_skips_or_duplicate_events`、`unordered_full_and_incremental_restart_cleanly_without_resumable_checkpoints`、`finalized_full_scan_reuses_its_sealed_metadata_after_pod_loss` |
| 增量扫描 | 增量轮中断+恢复;持久事件后注入 DB 故障,验证故障保留且 CH 状态正确 | 同上文件:`incremental_scan_preserves_the_database_fault_after_durable_events` |
| 断点续扫 | 硬中断(SIGKILL)+优雅中断(SIGINT)两种恢复,丢弃 Pod 本地态,断言无跳过、无重复事件 | `killed_scan_resumes_full_and_incremental_...` 主体;另有 `tests/lab/verify-scan-resume-completeness.py` |
| 全量迁移 | QUIC 中继断连(`DisconnectBeforeStatus`)、哈希不一致(`FirstHashMismatch`)、源根被替换(`ReplaceSourceRoot`);copy generation 启动/运行中断连、卡死、拒写、超时(MIG-GEN-01/02) | `tests/remote_process_e2e/mirror_faults.rs`、`tests/lab/run-notification-archive-local.py` |
| 增量迁移 | 增量代次+故障;增量失败后 rename(MIG-GEN-03);旧执行被 SIGKILL 后接管,验证 `phase="prepared"` 状态 | `tests/lab/run-notification-archive-local.py`、`tests/lab/copy_takeover.py`、`tests/lab/copy_generation_result.py` |
| 断点续迁 | 限速制造窗口→kill Sender→`--resume` 复用已确认前缀→dest 与 src 全量一致;`checkpoint_resumptions=8`;Receiver 被杀 Sender 必须非零退出不能 hang | `tests/remote_process_e2e.rs`:`test_remote_process_e2e_resume_after_sender_kill`、`test_remote_process_e2e_receiver_killed_sender_exits_nonzero`;`tests/lab/run-notification-archive-local.py` |

### 校验项一:callback 错误信息准确性 —— 有

- `tests/lab/run-notification-archive-local.py:755-757`:校验诊断事件 code 为 `copy_version_failed`、message 含 `AccessDenied`、`blocked_by_prior_version` 恰好 2 条。
- 同文件 `:814-818`:按 job_id 逐个校验故障原因(`callback_causes=10`)。
- `tests/lab/copy_takeover.py:112`:诊断事件必须全部是 `target_preserved`。
- `tests/scenarios/migration-generations.md`(MIG-GEN-07 规格):要求保留决定进 callback 时带源/目标路径、存在性状态、保留动作与具体原因,不得只记日志或静默跳过。

### 校验项二:错误计数准确性 —— 有,且较严格

- `detail.error_count` / `task_error_count` 多处精确断言:
  - `tests/lab/run-notification-archive-local.py:520,554,744-746,918,924,978,984-985,1000,1010-1011,1015,1057`
  - `tests/lab/copy_ready_cleanup.py:55-62,279,287`
  - `tests/lab/s3_complete_cleanup.py:80`
  - `tests/lab/scan_generation_result.py:304,690`
- 计数与终态一致性:failed ⇔ `error_count>0 or task_error_count>0`(`tests/lab/scan_generation_result.py:304`)。
- `tests/remote_process_e2e.rs` 的 `test_remote_process_e2e_partial_failure_exit_zero_with_nonzero_report`:解析 stdout 的 ERROR STATISTICS total 与退出码对账(并注释说明该场景 DB 关闭时 HTTP 回调 error_count 恒为 0,唯一出口是退出码)。
- `crates/app/tests/scan_resume.rs` 的 `assert_cumulative_observations`:`scanned_entries == observed_entries == 目录+文件+符号链接标量和`,重放不得虚增计数。

### 校验项三:ClickHouse 写入结果 —— 有

- `crates/app/tests/scan_resume.rs`:直连 ClickHouse(`LAB_CLICKHOUSE_DSN`)查
  `scan_resume_resume_case` / `base_resume_case` / `incremental_resume_case` / `state_resume_case`,
  校验 version/phase/incremental/generation/event_time、observed_entries、checkpoint JSON 内容、路径集合(`assert_paths`)。
- `tests/lab/copy_takeover.py`、`tests/lab/copy_generation_result.py`:查 `generations_*` / `notifications_*` 表,
  校验 descriptor、payload_json、代次 phase 和 commit 结果。
- `tests/lab/scan_generation_result.py` 的 `archived_reports()`:从 notifications 表读回 callback payload,
  验证"最终报告保存在 CH、callback 发送失败原因不入库"。
- `crates/db/tests/test_clickhouse.rs`:db 层集成测试(游标持久化、幂等事件、候选缓存等)。
- `tests/lab/hdfs_lab_clickhouse.py`:HDFS lab 的 CH 校验。

### 主要缺口

1. 无机器级断电,无 tc/iptables/netem 网络分区注入;"断网"只到进程 kill、QUIC/HTTP 断连、CH 代理故障这一层。
2. 扫描数据面(源存储)的故障注入基本只有 HDFS 客户端代理;NFS/S3 扫描中途源端断网未见注入。
3. 关键测试标了 `#[ignore]`,需要 lab 环境(真实 ClickHouse + `lab-fault-injection` 构建)才能跑,CI 默认不执行。
4. 规格文档自述未覆盖:任意时刻断电、所有取消点、跨主机部署、真实 NFS 稳定身份、所有 CLI/Web 组合。
