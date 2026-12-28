# DeepSync integration lab

See the [migration and cleanup regression guide](regression.md) for NFS, S3 and cancellation scenarios. [November validation records](../../docs/archive/validation/lab-2026-11.md) preserve the original measurements.

Python fixtures use [rust_cases.py](rust_cases.py) to resolve each scenario by
its function name against the selected binary's ignored tests. An absent or
ambiguous name stops the run. Cargo fixtures use the same package and build
options for discovery and execution. Run the selector tests with
`python3 -m unittest discover -s tests/lab -p test_rust_cases.py`.

The lab is shared by `nfs-rs`, `data-mover-rs`, and `deepsync-rs`.

Keep the provisioned runner labels `terrasync-lab` and `terrasync-rs`, the
shared key `/home/github-runner/.ssh/terrasync_lab` and the cross-repository
lock `/tmp/terrasync-lab-tests.lock`. Do not move the key used by data-mover.
Keep `terrasync-hdfs-loopback.service`, the `terrasync_hdfs` table and the
matching sudoers entry. Drain attempts before reinstalling the managed Python
modules with `hdfs-runner/install-managed.sh` and use fresh run IDs. Do not
reuse pre-rename build receipts or certification records.

`python3 tests/lab/run-notification-archive-local.py --mutable-catalogue` runs
24 real migration rounds across Single and two-replica ClickHouse, ordinary and
suspended-version S3 sources, and latest-only and versioned destinations. An owned
read proxy fixes LastModified while retaining real payloads, ETags, tags and version
IDs. Equal-sized overwrites with the same version slot must copy once; an unchanged
third round copies no data. Independent S3 reads check final bytes, tags, retained
source and exactly two ordered destination versions where history is enabled.
Source request counters require two data GETs and three scan-time tag GETs per
case, so the identity comparison adds no source reads. The test does not establish
content equality when the backend's observed identity also stays unchanged, source
purge safety, or whole-job throughput/RSS. Containers and their private data are
removed on exit.

`python3 tests/lab/run-notification-archive-local.py --version-metadata` runs
56 real migration rounds across Single/two-replica ClickHouse, latest/history
S3 destinations and quick/full verification. Each case denies source tag reads
twice, denies destination tag writes twice, recovers, checks an unchanged round,
and changes only an old source version's tags. It checks data-only versus whole
readiness, raw source facts, exact destination version bindings and archived
reports. An independent S3 client checks every body/tag/version, latest head and
retained source; proxy counters require zero data replay in all six incremental
rounds. HTTP 204 callback checks cumulative entry counts, each version failure,
source observation diagnostics and conservative retained ranges separately.
This does not establish recovery for ambiguous historical data publication,
source purge readiness, whole-job network budgets or throughput/RSS.

## 扩展名与写入确认门禁

CI 运行 DB 并发初始化、取消、失败重试单测及 `extension_cli`。Nightly 和 Release Validation
另调用同一个 [真实库工作流](../../.github/workflows/scan-extensions.yml)，可在本地执行以下命令。

```sh
python3 tests/lab/run-scan-generation-result.py --extensions
```

该入口使用下节相同的工具链，创建两分片各两副本的隔离集群及单副本别名 `solo`。
对当前 checkout 构建的 DB 测试二进制按名称查找并执行四个 ignored 用例，名称缺失或重复即失败。
前三个验证单副本确认和跨分片聚合。第四个在单副本注册查询和多副本拓扑查询上各注入断连、超时、取消，
验证并发首写等待、故障检测与三秒恢复窗口、取消退出，以及重试成功后实际使用的 quorum。
随后运行单机、多副本 CLI 与回调、单副本 CLI 的扩展名场景，检查实际 INSERT 参数、
拓扑查询闪断恢复、报告、取消和提交结果。发布任务只接受该门禁通过的同一个提交。
旧提交若缺少该入口，发布验证将失败。完整代次套件仍使用下节独立命令。

## 6000 万高基数扫描性能门禁

[Scan performance](../../.github/workflows/scan-performance.yml) 仅从 main 手动触发。
在同一台 Linux 实验机先后执行两次 release 全量落库扫描。按 `baseline` 选择一种对照。

- 留空时，先扫描 `SCAN_PERF_FIXED_SOURCE`，再扫描 `SCAN_PERF_SOURCE`。两棵只读目录须相互独立，
  目录结构、文件数和各文件大小一致，前者所有后缀均为 `x00000000`，后者为唯一后缀。
  两轮共用候选二进制，检查 SHA-256、目录数、文件总量和各自排名。两侧数据集由实验机预置。
- 指定支持有界报告的 main 祖先完整 SHA 时，对同一份唯一后缀输入比较该版本与当前版本。

使用仓库的
[历史基准](../../docs/perf/scan-performance-baseline.md)并发 16、批次 100000，
保留 PR #135 与 #137 的差值作参照。受控数据集与历史 NFS 数据不同，判定使用同机 A/B。
此项不覆盖增量、续扫、单副本或并发度扫描矩阵。

运行前核对以下条件。

- 实验机具备 Python 3.11+、Cargo 和足够的磁盘空间。通过仓库变量 `SCAN_PERF_SOURCE`
  指定只读本地挂载目录，必须独立于构建和结果目录。数据集为 6000 万个 1 字节普通文件，
  扩展名从 `x00000000` 至 `x59999999` 各一个，分散在子目录中。工作流不创建或改动源数据。
- `SCAN_PERF_CLUSTER` 指向本机 127.0.0.1:8123 上的专用测试集群，2 分片各 3 副本。
  使用隔离实验机的 default 用户，需要创建与清理临时库、刷新和读取完整 query_log 的权限。
  所有节点开启查询日志和 ProfileEvents，查询日志不抽样。脚本在扫描前后探测所有副本，
  按初始查询 ID 核对协调节点、实际分片、子查询数量和内存记录。两个分片等权，
  作业按 `cityHash64(job_id)` 路由，允许 ClickHouse 跳过无关分片。
- 各节点的 `tmp_policy` 使用独立的本地临时卷，每个策略只配置一个非 default 磁盘。
  实验机应保证这些卷互不共享文件系统，也不与数据写入或其他任务共用。门禁读取
  `system.server_settings`、`system.storage_policies` 和 `system.disks`，不修改服务器配置。
  约每秒采样各盘相对扫描前的已用空间增量，记录每个节点和同一轮采样总和的最大值。
  采样峰值可能漏掉短峰，不能视为精确瞬时峰值。有外部聚合写入但全程未观测到占用时判定证据不足。
- 手动填写允许的吞吐下降百分比、
  RSS 增长 MiB 和候选版本单轮拓扑判断查询上限。没有预设性能容差。候选版本必须记录拓扑查询，
  基线仅在其 Git 树中尚无 `crates/db/src/execution/quorum.rs` 时允许零次。
- 归档包括两侧 Git 提交和二进制 SHA-256、实测文件数和目录数、完成状态、吞吐、RSS 测量方法和曲线、
  节点查询证据、外部聚合及临时盘采样。保留 `reports.json` 中的原始终态报告。
  `query-log.json` 记录父子查询的终态、异常码、返回行数和资源用量。成功的扩展名汇总查询
  必须由协调节点返回一行。扫描或报告校验失败时也在清库前尝试归档异常查询。
  每轮随机建库，即使建库超时也执行幂等清理，并核对每个副本。失败时查不到报告或无法清理会将原因
  记入 `result.json`，保留原始错误。提交失败、统计不准确、证据不完整、清理未确认或超出预算均失败。
  CI 只用合成数据验证门禁逻辑。

## 扫描代次提交结果

```sh
python3 tests/lab/run-scan-generation-result.py
```

使用 Linux、Python 3.11+、Cargo、Docker 和 `nsenter`。构建以调用者身份运行，
隔离实验使用 root 或 `sudo -n`。入口从 Cargo 输出取得启用 `lab-fault-injection`
的 CLI 和回调驱动，在启动 ClickHouse 前核验两者并记录 SHA-256。构建缓存和本轮
可执行文件位于 Cargo 的目标目录。默认在临时目录保留构建日志、回调测试列表、
运行日志和场景报告，也可以用 `--output-dir` 指定一个新目录。

测试启动 ClickHouse 单机和两副本集群，核对 CLI、真实 HTTP 204 回调和归档报告。
覆盖全量、增量、续扫、提交前失败保留基线、提交后清理失败、提交响应中断、
回查断连和超时、重启后查证和补提。实验在回滚期间和补提之前重放旧提交，
并在发布前、发布应答丢失和发布后清理三个阶段取消任务。还验证同作业复制接管和纯流式省略字段。
集群增量使用单条批次强制轮换暂存分区，模拟旧分区删除应答丢失、持续超时和取消，
核对重放的分区身份、恢复窗口、未提交基线、续扫后的完整路径集合及暂存清理。
同一组扩展名用例还会在仅注册一个副本的独立集群 `solo` 上运行。代理检查实际 INSERT 请求的 `insert_quorum` 参数，单副本为 `1`，多副本为 `auto`。首次读取分片拓扑时断连，重试后核对确认策略和归档结果。

扩展名用例逐项核对全量和增量的 Top 20、同字节平局、大小写、无后缀、真实
`(others)` 与汇总项。仅在代理转发本次扩展名查询时降低分组数、内存、临时文件上限，
由服务端真实触发 158、241、396。核对应用错误码、无网络重试、未提交、查询及聚合临时文件清理，
再以原始配置续扫。另注入短暂断连、持续断连、读超时和取消，
检查未对账的报告省略分布、续扫总量守恒，以及提交成功但清理失败后恢复时不再查询排名。
另用 `cargo test --locked --test extension_cli` 检查无数据库扫描的 Top 5 和近似标记。
实验室只使用本轮容器和数据库，保留每轮 CLI 日志及 JSON 证据。

## 迁移代次提交结果

构建 `cargo build --locked --bin deepsync` 后运行：

```sh
LAB_DEEPSYNC_BIN=/path/to/deepsync \
LAB_COPY_RESULT_LOG_DIR=/path/to/new-results \
python3 tests/lab/run-notification-archive-local.py --copy-generation-result
```

单机和集群均以同一作业 ID 运行全量、增量、中途故障、重启和后续两轮增量，
逐轮核对终态、目录状态、数据库变更明细、文件内容及权限。故障覆盖提交前拒绝、
提交应答丢失后的已确认和待确认、静默应答超时、删源后目录事实清理失败。
待确认用例扣留 ClickHouse 回查响应，验证恢复预算耗尽后按执行身份取消仍在运行的查询、
关闭客户端连接及归档终态。
还检查删源后的全量重建、范围外目标保留及无数据库任务。支持 `--multi-shard`。

用 `cargo test --locked -p app --test copy_generation_result --no-run` 构建真实回调驱动，
以 `LAB_COPY_RESULT_CALLBACK_DRIVER` 指定测试二进制。驱动调用与 CLI 共用的迁移入口，
对照实际 HTTP 回调与 ClickHouse 归档。另行运行不设置该变量的 CLI 矩阵。

在获准访问现有 VM 104 的主机上，把 runner 换成
`python3 tests/lab/copy_generation_nfs.py`，可在独占 NFS 4.1 前缀复测待确认与后续多轮恢复。
它用稳定文件身份验证真实重命名及零重传，并撤销本次挂载和前缀。

同一 runner 的 `--copy-independent-failures --multi-shard` 覆盖增量比较阶段并发失败。
代理等两个 worker 都发出比较请求，再让真实 ClickHouse 返回不同的查询错误。
每个场景独占新建的目标目录。CLI 和回调驱动的故障轮都显式启用目标清理，验证两个根因各计一次、目标保留、基线未发布。
无故障重跑沿用相同清理策略，验证删除一项且目标内容与源端一致。设置回调驱动时还验证 HTTP 重放沿用同一事件身份及累计值。

## Direct 取消回归

`verify-direct-cancel.py` 在真实远端 Local 目标和 QUIC 链路上验证 Direct 取消。
先构建 `cargo build --release --bin deepsync` 和
`cargo test -p app --features remote --test direct_cancel_real --no-run`；后者输出独立测试二进制路径。

```sh
timeout 1200 python3 tests/lab/verify-direct-cancel.py \
  --binary /path/to/release/deepsync \
  --sender-test-binary /path/to/direct_cancel_real-HASH \
  --work-dir /tmp/deepsync-direct-cancel-RUN \
  --run-id nightly-direct-cancel-YYYYMMDD-HHMM \
  --ssh-key /path/to/terrasync_lab
```

默认在目标 VM `10.131.9.13` 启动正式 Receiver，业务连接走 `10.10.1.13`；
runner 调用 `prepare-run.sh`／`cleanup-run.sh`，只写本次 `/var/lib/terrasync-ci/<run>/`。
该目录和源端、目标端 sudoers 授权的 `/usr/local/sbin/terrasync-lab-nfs-status` 由 VM 预置，产品改名时保留。
测试 Sender 使用生产 QUIC transport，在远端确认私有补丁已接收或原生文件校验开始后
主动关闭连接。阶段确认使用 Linux `/proc/<pid>/fdinfo`：basis 读取为 positioned read，
校验使用顺序读取；测试不依赖固定睡眠来猜测阶段，也不向生产代码加入暂停入口。

默认每项使用 2 GiB 文件和 16 MiB 差异。分别检查接收中断不改目标、校验中断保留已写内容
但不发布元数据、不报告业务成功、三秒内取消退出、进程及临时文件收尾；每次中断后用正式
CLI 对同一目标重新执行，独立核验 SHA-256、大小、inode 和 mode。报告同时记录两次正常重试
及清理结果。此测试覆盖 Direct 的真实 Local 目标，不代表其他 backend 或其他写入策略的
故障矩阵已通过。

| Role | Management | Data | Services |
|---|---|---|---|
| Controller | 10.131.9.11 | 10.10.1.11 | GitHub Actions Runner, ClickHouse |
| Source | 10.131.9.12 | 10.10.1.12 | NFSv3, NFSv4.1, RustFS |
| Destination | 10.131.9.13 | 10.10.1.13 | NFSv3, NFSv4.1, RustFS |
| Worker | 10.131.9.14 | 10.10.1.14 | RustFS, fault injection |
| HDFS NameNodes | 10.128.135.160, .162 | 10.30.3.160, .162 | HDFS HA, RPC 8020 |
| HDFS DataNodes | 10.128.135.161, .163, .164 | 10.30.3.161, .163, .164 | HDFS data 9866, KDC 88 on .164 and .161 |

Every run must call `prepare-run.sh` with a unique `nightly-*` or `release-*`
identifier and call `cleanup-run.sh` from an `always()` step.

Outside the HDFS cluster, management traffic uses `10.131.9.0/20`. Test data uses `10.10.1.0/24`.
Credentials are provisioned on the self-hosted runner and must not be committed.

`python3 tests/lab/run-version-entry-count-local.py` provides an isolated real S3 check for
versioned-source full-copy accounting. It requires local `docker`, `nsenter`, `boto3`, cached
Rust dependencies, and a cached RustFS image (`MIGRATION_S3_IMAGE` overrides the image).
It seeds 20 versions, runs the app copy pipeline into latest-only and versioned targets, checks
one completed entry in the statistics/progress report, and independently verifies one versus
20 destination versions and the retained source. A proxy then denies source tag reads: all
20 data versions must remain published, failure accounting must be one entry, and a real HTTP
callback must receive and acknowledge all 20 version-specific reasons. Denied source data reads
also check that later versions and history segments stop publishing, with one failed logical
entry across segment sizes 20 and 10. Success and source-metadata failure additionally run
with segment sizes 1 and 7: each target has all 20 versions, completion or failure counts
remain one, and the captured metadata failure causes no repeated tag requests. Its container and volumes are removed on exit. This check does
not cover ClickHouse acknowledgement, callback outages, or the shared network recovery window.

The runner also seeds a nonempty `a/`, `a/file`, and an empty marker. It verifies one
`copy_skipped` callback event and cumulative `skipped_count=1` with zero errors to Local;
object destinations preserve the complete key, bytes, child, marker, and the history actually
exposed by the source provider. The cached RustFS image stores slash keys as one `null` version
even in a versioned bucket: the runner records the pre-copy version list and requires the
source to remain identical afterwards; it does not claim a real 20-version slash-key history.
The 20-version skip-count and remote classification cases use deterministic observations.
Ordinary `payload` version history is independently checked against 20 real versions above.

An additional target proxy refuses every tag PUT with HTTP 403 while forwarding data
operations to the real S3 service. Whole-entry quick/full copies and history segments
of size 1/7 must each retain all 20 data versions and count one failed entry. The two
whole-entry runs deliver 40 concrete version errors to an HTTP 204 callback, each
reporting 140 copied bytes. Independent inspection reads every retained target
version and checks the original 20 source versions. Proxy counters require 80 data
PUTs, 80 tag refusals and exactly 20 full-verification data GETs: metadata failure
must not skip selected data verification. These checks cover the app's captured
metadata-plan integration and data-only failure evidence; they do not prove source
purge readiness or metadata repair without retransmission in the next generation.

It also counts source tag requests through a deny-on-unneeded-read proxy. An explicit metadata
scope for filesystem output reads only the child and empty marker tags (two requests), while
the nonempty slash object's tag endpoint is denied and must receive no request. Latest-only
output keeps all 20 source history records available for ordering and cleanup decisions but
requests tags only for the latest version (one request); all old-version tag endpoints are
denied. These are source scanning checks, not evidence of remote handshake scope propagation
or whole-job throughput/RSS equivalence.

The same runner also disconnects a required event consumer while another consumer's queue is
full. Against real versioned S3 it checks that the sender returns a typed failure after the
first published version, starts no later history version or delivered entry, releases its
active-entry counter, and retains all 20 source versions. Required-consumer failures latch
across broadcaster clones; blocked sends to other queues are cancelled. This is a prerequisite
for stopping safely when diagnostic persistence fails, not validation of diagnostic spill or
replay itself.

`python3 tests/lab/run-notification-archive-local.py --catalogue-recovery` checks
catalogue batch replay within the shared database execution scope. Its 32 cases
cover Single/one-shard-two-replica Cluster, latest/history target slots, normal,
flash disconnect, committed write with a lost acknowledgement, recovered timeout,
persistent disconnect/stall, permission rejection and cancellation. The proxy
checks one deduplication token across retries. Merge thresholds are reduced only
on owned test tables; raw reads without FINAL must contain exactly one batch,
with the same sequence, execution, working state, target-version mapping,
readiness and native metadata snapshots. Successful probes do not reset the failed
write's window: sustained loss exits around 3.05 seconds, silent loss around 4.2
seconds with the 1-second detection budget, and cancellation around 0.5 seconds.
HTTP 403 is attempted once. This validates the batch mechanism; copy-worker shared
scope integration, early source removal, directory finalization and throughput/RSS
acceptance remain separate work.

`python3 tests/lab/run-notification-archive-local.py --copy-generations` reuses the
isolated ClickHouse pair for migration-generation tests. Against both Single and the
one-shard/two-replica Cluster it checks previous source-retaining/deleting policies,
completed/incomplete generations, present/missing copy rows, policy persistence on reopen
and commit, and clearing the base after a source-deleting generation for either current
source policy. A controlled
proxy disconnects and silently stalls policy reads: the typed failure must propagate,
the policy must remain unchanged, and each request returns within its bounded timeout.
A real Local copy then verifies that switching to source deletion classifies an unchanged
entry without copy work, deletes its source, and leaves the target bytes, inode and ctime
unchanged. After a real Local copy and protected source purge, both a completed and an
incomplete source-deleting generation must switch to full when retaining the source again,
with no reverse-delete candidates and the existing target bytes, inode and ctime unchanged.
The same suite also leaves three compared generations uncommitted, commits a
selected subset, and deliberately makes an unselected old row's binary state
collide with the next working state. Only the currently selected unchanged file
is source-purged; outside files/directories remain, the unselected target directory
mtime is unchanged, and no file retransmission is requested. Preparation rebases
old rows to C; execution identity still limits cleanup to the current selection.
This component suite uses catalogue selection batches and Local IO. Actual window
planning is exercised separately by `--request-policy`.
These are catalogue/cleanup contract checks; they do not validate the pending
change to delete before asynchronous database confirmation, the whole-job failure callback,
version-history purge, six-replica topology or throughput/RSS targets.

`python3 tests/lab/run-notification-archive-local.py --copy-contracts` runs nine
additional catalogue contracts against an owned real Single deployment. It checks
explicit execution scopes, accepted empty generations, binding rejection, pending
rename acknowledgement after restart, ordered unconfirmed history versions,
nullable ownership, duplicate observations and directory-marker intents. Fixtures
establish a preceding generation explicitly; first Full preparation must not
silently inherit rows written before any accepted copy request. This runner skips
the separate six-replica topology tests and does not certify history publication
replay in app, which remains guarded.

`python3 tests/lab/run-notification-archive-local.py --version-catalogue` adds an
owned RustFS service to the isolated ClickHouse network. It executes eighteen actual
migrations across Single and the two-replica Cluster: four distinct source versions
to latest-only and history targets, two new source versions in one incremental entry,
unchanged incremental runs, a failed historical incremental run, and latest-only
runs after source delete markers are added. Sixteen runs succeed; two fail as injected.
It checks archived plans, selected bytes and logical inventory/delivery counts;
latest-only base remains one slot with raw source version identity, while the
successful history base grows from four to six versions. Independent S3 reads verify
all payloads, chronological publication order, six retained source versions and no
extra versions on unchanged replay. A source proxy denies the first new version's
data GET: each failed run counts one entry, reports that version's actual error and
the later version's blocked reason, starts no later data GET and leaves the target's
four successful historical versions intact. All four version errors reach HTTP 204;
accepted details clear, cumulative errors remain, and final Failed reports are archived.
Latest delete markers retain the existing latest-only target payload and report one
structured preservation event per deployment without task errors. `--copy-generations`
separately tests same-size/same-mtime version changes, raw tag recovery, unacknowledged
writes and source version reversal across three further uncommitted generations.
Earlier confirmed physical rows are deliberately retained: unconfirmed tombstones
must prevent their resurrection. These runs do not certify version-to-target metadata
retry mapping, unknown publication recovery, permanent history purge, or throughput/RSS.

`python3 tests/lab/run-notification-archive-local.py --scan-wire` runs three shared
scan-storage regressions on the owned two-replica topology: schema availability,
key staging with event replay, and native observation roundtrip/merge/deletions.
It checks the shared row/schema change without claiming six-replica topology or
whole-job fault/performance coverage.

`python3 tests/lab/run-notification-archive-local.py --retention-events` checks the
existing source-deleting migration's target-preservation branch against real Single and
two-replica ClickHouse, real Local target contents, and an HTTP 204 callback. Twenty
deterministic S3 history observations plus one directory produce two entry-level retention
events, no delete/rename/error counts, and 21 preserved base rows. The HTTP receiver checks
structured unknown-presence details; sender checks details cleared after receipt, cumulative
count retained, and final reports still queryable in ClickHouse. S3 source history is a
deterministic fixture, not a real S3 protocol run. This component suite does not validate source-presence probing or whole-job
throughput/RSS; actual window plans have separate request-policy coverage.

`python3 tests/lab/run-notification-archive-local.py --request-policy` checks the
task-owned SourceCleanupPolicy against owned Single and two-replica ClickHouse.
Three uncommitted attempts deliberately use a global source-retention setting
opposite to the request, then independently read the persisted request policy.
The same suite now checks Local packaged-mode rejection, invalid filters, missing
file lists and changed bindings before consumer startup. Rejections retain source
bytes; changed bindings also retain the original target and base. Invalid database
configuration still reaches the callback through the notification-only fallback,
returns the original typed error and starts no copy; that invalid database cannot
archive its report. A controlled proxy additionally disconnects/stalls startup
ClickHouse probes, then restores access when notification archival begins. Both
Single and Cluster report one task error, receive HTTP 204, preserve source bytes
and archive the final report. Observed total times including final notification
were 83/310 ms for disconnect and 1089/1306 ms for stall with one-second read
budgets; these are startup cases, not whole-job recovery/cancellation evidence.
Both deployments together cover 14 rejected Local requests. Successful Local
full and subsequent incremental runs verify actual target bytes, distinct
execution identities, correct full/delta report kinds, and two archived final reports per deployment without a callback.

The request suite also executes 48 successful Local migrations with include,
exclude and combined relative-time predicates across both database deployments.
Windows move out and back; only newly selected data transfers, outside facts and
targets survive, unchanged selected sources can be deleted, and a previous
source-deleting run forces the next run to full. Each actual mode, fixed filter
time, preservation policy and transferred byte count is checked against both
the HTTP callback and the separately queried final archive. Six changed-binding
requests leave the accepted descriptor intact. Ten additional successful runs
cover recovery after an accepted request's preparation is rejected with a real
HTTP 403, loss of base without loss of binding, and source-deleting rename copying
the new path while preserving the old target. Six rejected/failed lifecycle runs
check preparation readiness, mirror conflicts and changed bindings after base
removal. This is not a whole-job network/cancellation budget, asynchronous source
purge, full version-history, distributed fencing, or throughput/RSS certification.

`python3 tests/lab/run-notification-archive-local.py --source-absence` exercises
incremental target reconciliation against owned Single and two-replica ClickHouse
and actual Local source/target paths. Cases distinguish an unobserved but present
file/directory from a truly absent source, retain unknown descendants without
recursive deletion, and copy a new hardlink path while retaining the old target
and both confirmed catalogue facts. The hardlink association uses deterministic
NFS-shaped identities; it is not a real NFS protocol result. Events are checked
before production DatabaseConsumer processes them; HTTP delivery uses the separate
retention suite. The pinned data-mover namespace-read runner separately injects
real S3 disconnect, timeout, permission, cancellation and recovery. These checks
do not certify target ownership guards, whole-history absence, atomic cross-store
absence/delete, remote reconciliation, or the complete network/performance matrix.

`python3 tests/lab/run-notification-archive-local.py --rename-generations` uses real
ClickHouse Single and the two-replica Cluster to compare the same file/directory,
verify its persisted state changed, inject a connection failure, and reopen with
a new path observation for that same stable identity. It covers one, two and five interrupted rounds:
committed state stays fixed, working state stays fixed, and the final rename resolves
from the confirmed old target path. Occupied/swapped paths must copy before replacing
confirmed facts; an already copied new target must not be overwritten by an older rename.
A component case runs real Local target rename for an unfiltered source-retaining
policy, keeping the source. Source-deleting plans preserve old targets instead;
stable-identity file and directory observations must still produce copy work for
the new path. The actual Local source-deleting path is covered by `--request-policy`.
Source stable identities in the component cases are deterministic
NFS-shaped observations; this does not claim a real NFS/CIFS source, whole-process
SIGKILL, whole-job callback, or throughput/RSS validation. Local execution tests
separately recover an already-moved but unrecorded target by copying current source
bytes, including explicit full verification; recovered missing-path errors stay in logs.

## 双进程准入和终态回调

`python3 tests/lab/run-notification-archive-local.py --remote-request-policy`
仅使用本机 HTTP 接收端，无需 Docker 或数据库。验证删源策略拒绝、同一检查点目录互斥和
换目录后地址无效三项准入失败。前两次执行都在首次投递时断开连接，要求重试内容一致，
HTTP 204 后收到更新序号的汇总。第三次执行持续返回 503，要求同一批最多发送四次。
每次执行均检查任务错误计数和凭据脱敏。

## 双进程中断和终态回调

`--remote-terminal` 只启动隔离的 RustFS，双进程完全无库。需要本地缓存 `rustfs/rustfs:latest` 镜像并安装 Python 的 boto3。构建 CLI 和启用 remote 的 [回调驱动](../../crates/app/tests/copy_generation_result.rs)，从 Cargo 的 Executable 输出取得驱动路径。

```sh
cargo build --locked --bin deepsync
cargo test --locked -p app --features remote --test copy_generation_result --no-run
LAB_DEEPSYNC_BIN=/path/to/deepsync \
LAB_COPY_RESULT_CALLBACK_DRIVER=/path/to/copy_generation_result-HASH \
python3 tests/lab/run-notification-archive-local.py --remote-terminal
```

[实验](remote_terminal.py)在源端打开、子目录列举和文件读取期间向真实 CLI 发送 SIGINT。另由驱动在子目录列举阶段验证 HTTP 收到明细后断连、重投成功和持续拒绝。逐轮比对源与目标、两端进程退出、终态回调原文、事件身份和 HTTP 回执。日志中的 `signal_to_exit_ms` 从发出 SIGINT 计到两端均退出，包含终态收尾时间。

## 通知归档与确认

`python3 tests/lab/run-notification-archive-local.py` validates the database notification archive
in isolated ClickHouse single-server and one-shard/two-replica deployments, with an embedded Keeper.
It requires `docker`, `nsenter`, cached Rust dependencies, and
`clickhouse/clickhouse-server:26.3-alpine` (`NOTIFICATION_CLICKHOUSE_IMAGE` overrides the image).
The repository uses the `deduplicate_insert` setting introduced in
[ClickHouse 26.2](https://github.com/ClickHouse/ClickHouse/blob/master/docs/changelogs/v26.2.1.1139-stable.md),
so older test images cannot execute the current database client settings.
The runner checks 1024 archived errors, reopen/replay, late inserts after ACK, discovery of a late
event behind a pagination cursor, exact final-failure
payloads, and byte-bounded reads of 800 KB payloads. Its proxy injects disconnects, lost write/ACK
responses, and silent response stalls; a real readonly setting checks confirmed refusals separately.
Only its own databases, containers, volumes, and configuration directory are removed on exit.
The runner also exercises the app's final callback lifecycle through real HTTP: disconnects,
HTTP 500, redirects, silent stalls, and recovery within four attempts. HTTP 2xx alone
is receipt success, including empty 204 and arbitrary 200/202 response bodies; redirects are disabled. It checks byte-identical
retries, retained unacknowledged diagnostics, the exact final report archived after exhaustion,
and archival during an already-cancelled task scope, successful HTTP delivery, or no configured
callback. Callback delivery failure causes remain only in logs; they are excluded from the
archived envelope. Final reports remain queryable after ACK via
`ClickHouseDatabase::final_report` (round, attempt, sequence). The job-scoped
`notifications_<sanitized_job_id>` table stores kind 2 for reports and delivery_revision 0/1
for pending/ACK, with the exact report in the envelope's `payload_json` field.
The archive proxy separately checks lost initial-write/ACK replies, disconnects, and silent
stalls during that lifecycle. Normal final HTTP delivery has a shared two-second budget,
plus at most one second shared by initial archival and durable ACK; cancelled lifecycle
uses 500 ms for each. Expired archival has an unknown write outcome and does not claim delivery.
The app journal tests drive 1280 version failures through the real statistics consumer and bounded
broadcast queue. They check 64 failed entries, all 1280 unique diagnostics delivered in pages,
a memory prefix of at most 64 events during healthy archival, and no recounting during replay.
Lost archive/confirmation responses recover without duplicate accepted HTTP details. Restored
pending confirmations and stale checkpoints cannot resend already confirmed events.
A restored empty checkpoint must still discover diagnostics archived after that checkpoint. Cancellation
retains an unknown archive prefix for idempotent replay. Persistent write disconnects and stalls
stop the producer even while database reads succeed; the identified incident has one shared
three-second recovery window, with a separate one-second request detection bound. Final reports
have `diagnostics_complete=false` if collection or delivery cannot be completed in budget.
These checks cover the notification chain, not the full source/target network fault matrix,
whole-worker cancellation, or throughput/RSS parity of the complete migration.

NFS fixtures use UID/GID 1000 to match the non-root GitHub runner, allowing
metadata preservation to be verified without privileged local writes.

The self-hosted runner uses the same environment as `data-mover-rs`. It must
provide `LAB_S3_ACCESS_KEY` and `LAB_S3_SECRET_KEY`, Python 3 with `boto3`, and
the `terrasync-lab` SSH key. Direct data-network traffic must bypass any system
HTTP proxy. Rust 1.95.0 with Clippy and rustfmt must be preinstalled; nightly
sets `RUSTUP_TOOLCHAIN=1.95.0` and verifies it instead of downloading tools at
runtime.

The DXN matrix uses the NFSv4.0 export `10.128.135.141:/labenv-nfs`
and private unversioned bucket `deepsync-rs-nightly-dxn` at `10.131.7.201:8184`.
The runner must be authorized by the NFS export client allowlist. NFSv4.0
uses the runner's numeric UID/GID and a separate `ci-<uid>/<run-id>/single-process-matrix`
directory so root squashing does not change the local fixture owner's identity.
Before the first NFSv4.0 cell the producer records the export and AUTH_SYS identity.
Reconciliation checks that record, removes only `ci-<uid>/<run-id>`, and verifies
that a fresh lookup returns NotFound. A changed export or identity blocks deletion.
The full `TS-SINGLE` matrix reads the dedicated CIFS identity from
`LAB_CIFS_NIGHTLY_USERNAME` and `LAB_CIFS_NIGHTLY_PASSWORD`. Nightly and Release
validation bind these Actions secrets to the matrix and its recovery step. The DXN profile
also requires `LAB_DXN_S3_ACCESS_KEY` and `LAB_DXN_S3_SECRET_KEY`.

`run-e2e.sh` retains the directed 4-by-4 compatibility suite across Local,
NFSv3, NFSv4.1, and standard S3, verifies every destination by
SHA-256, and independently runs quick and full integrity checks. It also covers
same-backend incremental synchronization and the local filter contract. The
nightly workflow separately runs the real two-process QUIC tests. Each run uses
an isolated ClickHouse database that is created and dropped for every run.

Nightly and Release reach the five-node `hdfscluster` through `with-hdfs-tunnel.sh`:
NameNodes `10.30.3.160/162`, DataNodes `10.30.3.161/163/164`, and the
primary and replica KDCs on `.164/161`. Both HDFS gates hold the shared lab
lock while the wrapper opens loopback-only forwards and installs per-process
HDFS, Kerberos and hostname configuration. The client keeps the `hdfscluster`
nameservice.

Startup tries SSH gateway `10.128.135.164` first and `10.128.135.161` second.
Each candidate has a 10-second readiness budget. A private Unix socket checks
TCP routes through the same authenticated session. Readiness requires both
NameNodes, at least two DataNodes and at least one KDC. After a failed attempt,
the wrapper reaps that SSH process before starting the next. In normal mode it removes the
readiness socket before launching the gate and records the selected gateway
in the HDFS routing fingerprint. The Kerberos configuration lists the reachable
KDC first and includes the other for client failover. TCP readiness proves
reachability. The existing HDFS operations prove authentication and service
availability. The wrapper requires Bash 5.1 or later to monitor its children. If SSH or the
fault proxy exits during a gate, the wrapper stops the command group and fails
the gate. A managed gate has ten seconds to reap its receiver after losing
the tunnel. Normal managed cancellation retains its 65-second deadline.
The wrapper only tries another gateway before launching the workload.

On a dual-KDC runner, the manual Nightly input `certify_hdfs_kdcs` checks
both KDCs through the selected gateway before preparing fixtures. The
wrapper's `--certify-kdcs` mode uses MIT `kinit`, separate single-endpoint
configurations and a fresh in-memory ticket cache in each process. It
reports each result and starts the command only after both checks pass.
Hold the shared lab lock for manual calls to this mode.

For the data-mover fault gate, `with-hdfs-tunnel.sh --client-faults <command>`
attaches a fault proxy to the same firewall-guarded NameNode and DataNode
listeners. It forwards through the selected gateway's private Unix socket and
exposes a per-run control socket to the command. Faults affect only those test
connections. Kerberos uses the existing direct forwards. Use Python 3.11+
and hold the shared lab lock throughout the run. Inside the wrapped command,
call `python3 "$LAB_HDFS_CLIENT_FAULT_PROXY" "$LAB_HDFS_CLIENT_FAULT_SOCKET" state`
to inspect active connections and affected counts. Replace `state` with
`down dn1` to disconnect a target or `stall namenodes` to drop traffic silently.
Targets include `nn1`, `nn2`, `dn1` through `dn3`, `namenodes` and `datanodes`.
Use `clear` before cleanup. This closes stalled streams and permits fresh
connections without replaying dropped bytes.

The runner-only directory `~/.local/share/terrasync-hdfs-ci` contains
`tunnel_key`, pinned `known_hosts`, `client.keytab`, and the extracted Ubuntu
`libnss-wrapper` library under `pkg/usr/lib/x86_64-linux-gnu/`. Install pins for
both gateways, restrict the forwarding key on each to the seven approved
NameNode, DataNode and KDC destinations, and provision the replica for the
same Kerberos realm and principals. The gateway SSH account remains
`terrasync-fwd`, which is provisioned independently of the repository name. The
HDFS principal remains `terrasync-lab-ci@HDFS.INTERNAL` and owns only its private
base path under `/tmp/terrasync-nightly/terrasync-lab-ci`. Keep node service and
administrator keytabs off the runner.

Stage the updated `hdfs-runner/loopback.nft` to
`/etc/terrasync-hdfs/loopback.nft` and apply it through the existing systemd unit
while holding the lab lock and with no running tunnel. The rules reject access
to the seven forwarded address and port pairs from every OS UID except the CI
UID 1000. The installed read-only sudoers rule lets the wrapper validate that
table before opening SSH. During rollout a runner with the exact previous table
continues to use the primary gateway and KDC only. Any other rule mismatch stops
before forwarding. Jobs running as the same runner account share its trust
boundary.
The HDFS connector currently does not expose a typed cause for every
connection-stage failure, so cleanup reports `connection_unknown` when that
cause is unavailable; operation-stage failures retain their typed class.
Release checks that the selected ref includes the v2 tunnel, v7 lifecycle, v3 matrix
runner, evidence writer and matching validator before preparing fixtures. Both workflows hold the same lock through
matrix cleanup. Direct callers can set their own HDFS location, principal,
configuration directory, keytab, `LAB_HDFS_BASE_PATH` and routing fingerprint.
The default principal and base path match the isolated CI directory.

The HDFS certification runs the pinned `data-mover` revision against the
lab's Kerberos HDFS cluster. It exercises single-process and separate QUIC
sender/receiver HDFS copies, verifies the results through a data-only
readback, and checks missing configuration and invalid credentials.

On runner VM 102, stage the reviewed sources under a directory writable only by root.
Install the managed certification from that staging directory. Restage and
reinstall when the checkout changes the managed worker or fixture.
The existing root-owned `/usr/bin/clickhouse` must match the SHA-256 approved
for that runner. Run as the host administrator:

```bash
tests/lab/hdfs-runner/install-managed.sh github-runner "$APPROVED_CLICKHOUSE_SHA256"
```

The installer enables the runner's lingering systemd user manager, its
cleanup timer, and a private 2 GiB scratch tmpfs. The worker and service exit hook must match
the checkout used by Nightly. Use a dedicated `CARGO_TARGET_DIR` and run
`python3 tests/lab/hdfs_lab.py build` from a clean checkout. It verifies the
host executable paths reported by Cargo and records both source revisions
and both executable digests. Run
`python3 tests/lab/hdfs_lab.py run "$RUN_ID" --output "$OUTPUT_DIR"` with the
same `CARGO_TARGET_DIR` as `github-runner`, with `XDG_RUNTIME_DIR=/run/user/1000`
and its user D-Bus socket. Admission checks the receipt against the checkout
and the copies it stages for the worker. The runner UID shares the existing
trust boundary across repositories. Docker, shared ClickHouse, and the HDFS
SSH forwards use their existing runner configuration.

Nightly first waits up to three hours for the shared lab lock, subject to the
job timeout. It releases the lock before launching the managed attempt so
queueing does not consume the service runtime. A competing job can still
acquire the lock during handoff. The worker always acquires its own lock.

Each attempt gets a private loopback ClickHouse server and data directory.
The systemd unit owns the test processes, SSH and ClickHouse in one cgroup.
It keeps a copy of the existing lab lock descriptor even if the main
process is killed. Setup waits up to 120 seconds for the lock, the unit runs
for up to 40 minutes, and stopping it allows up to 75 seconds before
systemd signals remaining processes. The caller renews a 90-second lease.
The independent timer stops abandoned attempts and reconciles local
resources after verifying that the cgroup is empty. It checks the lease at
30-second intervals. If it cannot prove quiescence, it leaves the private
files and any retained lock in place for a later check or operator action.

Persistent records live at
`~/.local/state/terrasync-hdfs-managed/<run-id>/state.json`. A rerun with the
same ID reports the current record immediately and succeeds only for an
already published certification with build evidence. The original caller owns the lease and
certification. For a fresh attempt use a new run ID.
Use `hdfs_lab.py reconcile <run-id> --cancel --output <directory>` to stop
and inspect an attempt, or omit `--cancel` to observe an active one.
The recovery command performs local operations only. The gate uses Linux
pidfds to wait for and stop the original receiver. A terminated receiver or
an unconfirmed exit leaves the remote scope for manual verification. For an
unknown or failed HDFS cleanup, use the recorded scope and routing details to locate
the original cluster and verify it independently before manual cleanup.
A known alias or routing fingerprint alone does not prove cluster identity.

The data-mover HDFS configuration supports an administrator-verified list of exact
NameNode Kerberos service principals. The driver still refuses `--delete-verified-hdfs-run`
until the new registration, scope ownership and cross-gateway acceptance conditions are met.
Keep existing Block Pool ID scopes for independent operator verification.
Never retry a guarded cleanup with the unverified command.
See the [acceptance criteria for future cross-gateway cleanup](../../docs/specs/2026-12-13-hdfs-cross-gateway-cleanup.md).

The systemd stop hook records the actual worker exit before cleanup. The
workflow publishes a diagnostic artifact for failures and cancellations,
with a separate certification artifact only after the gate, local cleanup,
HDFS cleanup, and report publication have passed. Other Nightly storage
and ClickHouse tests continue to exercise their existing database endpoints.
Previously leaked databases on shared ClickHouse require a separate
operator review.

`run-single-process-matrix.sh` produces the `TS-SINGLE` cell evidence.
`reconcile-single-process-matrix.sh` finalizes and validates the gate. The full
matrix covers 64 ordered pairs of Local, NFSv3, NFSv4.0, NFSv4.1, FAS2750 CIFS,
standard S3, DXN S3, and HDFS. Each cell preloads its source, uses the
protocol-neutral `Storage + run_local_transfer` path, verifies the copy with
BLAKE3 and compares the fixture and destination readback SHA-256 digests.
Nightly and Release require all 64 cells. The latest preload, copy and readback
attempts must succeed for each cell with the expected endpoints. The latest
attempts must also confirm CIFS setup and HDFS, CIFS and DXN cleanup.
`TS_SINGLE_DEFER_CIFS=true` runs the 49 non-CIFS pairs as a diagnostic.

Recovery reports retain the producer outcome, the initial finalizer outcome,
and the lifecycle step outcome separately when known. The wrapper records the
initial finalizer's exit outcome before releasing the lab lock. A finished,
successful producer with a failed lifecycle or initial finalizer reports
`failed`, even if cleanup eventually passes.
A producer that stops before finishing the matrix reports `incomplete`.
A completed collection with failed cells reports `failed` and a nonzero
execution code. An unexpected tunnel exit reports failure even when its
child receives TERM. Explicit workflow cancellation takes precedence. Known phase outcomes are persisted and cannot be downgraded by later
reconciliation; unknown outcomes are omitted and unconfirmed exit codes remain null.

Dispatch Release validation from `main`. It defaults to the dispatch commit.
A supplied branch, commit or tag must resolve to a commit reachable from
`main` and include `TS-SINGLE lifecycle contract v7`, `tests/lab/run-s3-complete.sh`
and `tests/lab/s3_complete.py`. The job checks the
selected checkout before starting lab checks or fixture setup. Version 7
requires `target/release/deepsync` and the `deepsync-single-matrix` evidence
root. A v6 checkout can still produce the old binary and evidence paths.
Release runs the slow Complete test with the default-feature CLI, then builds
the all-features binary for the matrix, checksum and release validation artifact.
The opt-in profiling build needs Tokio tracing configuration, and
the licensed build needs its own runtime credentials.

Enforcing the dispatch ref at runner admission requires GitHub runner-group
policy that allows only trusted workflow paths pinned to protected refs.
Workflow YAML guards can be edited on other dispatch refs. Verify this policy
for every runner with lab access before relying on the workflow as a security
boundary.
[GitHub runner-group policy](https://docs.github.com/en/rest/actions/self-hosted-runner-groups#update-a-self-hosted-runner-group-for-an-organization)

The producer requires a clean checkout, including untracked files. It captures
HEAD and the resolved data-mover commit from the lockfile before building, then
checks the source again after building and before finishing. A dirty source
report has no exact commit and cannot pass validation.

Upstream Nightly keeps `deepsync_nightly`. The `charkywj/deepsync-rs` fork sets `LAB_CIFS_NIGHTLY_SHARE=ds_fork_ci` in both the
matrix and recovery steps. Its separate 2 GiB volume has no NFS export rules,
disables symlinks on the share and grants access only to the configured test
account. Keep the same share and identity for the entire run, including retries.
The driver rejects other shares and mismatched identities. The DXN S3 endpoint
and bucket come from the fork's Actions variables.

With no share override, the CIFS profile pins the `deepsync_nightly` share at source `10.128.61.102`
and destination `10.128.61.103`. Both LIFs serve the same private namespace.
Keep the UNIX volume root owned by UID/GID 32001 with mode 0700, restrict the
share ACL to `USMP_TEST\dsnightly`, and keep `unix_symlink` disabled. The client
requires signed, authenticated sessions. Protect the volume from other writers
through SMB, alternate exports and local access. Trusted CI uses the shared lab
lock. Path-based ownership checks depend on this exclusive-writer property.

Before the first CIFS mutation, the driver durably records a receipt with the
run ID, a random share-relative scope and a private marker token. It records
the create intent before sending the request and the acknowledged exclusive
scope create before creating the marker. Cell writes require a record of the
destination's marker verification.
The driver derives each CIFS path from that receipt, the cell ID and the role.

Reconciliation checks each endpoint with a fresh connection. It recursively
removes only the matrix data subtree. Before deleting the marker, the driver
records whether the marker was verified on both endpoints during setup and
still present when cleanup began. This evidence lets a retry remove a late
cell create under the exact scope even after the marker is gone. Cell requests
can only create descendants of the scope. Removing the empty scope prevents
them from creating paths there afterward. Fresh checks confirm absence on both
endpoints. An unconfirmed scope create leaves cleanup failed and retains the
receipt and driver even when both endpoints currently show no directory. The
pinned CIFS namespace API cannot establish whether the create may still commit
or prove that a directory appearing later belongs to the run. A collision
leaves the scope for inspection. If either endpoint denies a cleanup check or
reports an ownership conflict, including an unexpectedly missing marker, the
reconciler stops CIFS cleanup on both endpoints. The block survives manual
and automatic retries. Transport failures and timeouts still allow recovery.
Finalization without two-endpoint verification authorizes only non-recursive
deletion of the private marker and empty scope.

The receipt, exact driver and incrementally written evidence live in the
self-hosted runner account's persistent
`~/.local/state/deepsync-single-matrix/<run-id>/` directory.
`TS_SINGLE_STATE_ROOT` overrides the parent directory for manual runs. Each
new run requires a fresh ID. A duplicate start fails and leaves the existing
state untouched. Automatic recovery, report publication and artifact upload
require confirmation that this attempt created the state directory. Use the
manual reconciliation command below to recover an existing run.
The run's temporary payloads and Kerberos caches are separate. Both workflows hold
the shared lab lock from production through reconciliation. A bounded
`always()` step tries to recover unfinished reconciliation. The workflows upload
the `evidence/` subdirectory on failure and cancellation. It includes operation
attempts, interrupted or unknown write outcomes, and allowlisted role, phase and
cause fields. Acknowledged mutations are recorded alongside any later error in
the same attempt. The private receipt and raw backend output stay on the runner. The pinned
data-mover CIFS connector formats SMB connect errors as text. The report
identifies known SMB statuses and transport errors with `adapter_diagnostic`
provenance and leaves other connect causes unclassified.

Claim and peer verification each have a 20-second deadline. Cell operations
have 120 seconds, with four seconds after TERM before forced exit. CIFS cell
preparation checks cancellation before directory creation and stops waiting
when cancelled. The pinned API cannot withdraw a pending create, so an
interrupted request has an unknown outcome and the owned scope remains subject
to reconciliation. The driver records successful cell preparation before
connecting to the cell, preserving the acknowledgement if that connection
fails. CIFS cleanup allows 30 seconds per endpoint. When one endpoint
confirms absence, the reconciler makes one fresh read-only check through the
other endpoint after a transport failure, timeout or unknown mutation outcome.
The operation supervisor holds the locks through cancellation, the kill grace
period and worker reaping.

The matrix refuses to start if either `LAB_HDFS_NAMESPACE_ANCHOR` or
`LAB_HDFS_BLOCK_POOL_ID` has a nonempty value. The runner treats two empty
Actions secrets as unset. For new Nightly runs, an administrator can register
the comma-separated list of exact NameNode Kerberos service principals in the
`LAB_HDFS_EXPECTED_NAMENODE_PRINCIPALS` Actions secret. Confirm the identities
and exclusive scope independently before retiring the legacy settings. Both
forms together still fail closed. Check other workflows using the same legacy
secrets before changing them. The new registration applies to this run on the
original tunnel only. It never authorizes cross-gateway recovery or cleanup
of older scopes. Test admission locally with
`python3 -m unittest discover -s tests/lab -p test_matrix_guard.py`.

Runs without a requested identity check retain the producer's one-time cleanup
on its live tunnel. An interrupted HDFS operation can leave directory creation
in flight. Preserve uncertain scopes and inspect the original cluster manually.

Recorded cancellation remains in effect even if reconciliation succeeds.
Cancelling a recovery changes the report status and preserves the original
phase outcomes. If Actions force-stops the job or the runner goes offline,
use the same runner account, run ID, credentials and endpoints to rerun
reconciliation under the lab lock.
Use the outcomes already stored for the run by omitting all three outcome
arguments.

```sh
flock --no-fork --wait 60 /tmp/terrasync-lab-tests.lock \
  tests/lab/reconcile-single-process-matrix.sh "$RUN_ID" --hdfs-tunnel
```

After `--hdfs-tunnel`, the optional arguments are producer outcome, original
lifecycle step outcome, and initial finalizer outcome, in that order. Each
accepts `success`, `failure`, or `cancelled`. Pass `""` for each unknown
outcome when supplying another one. This command records a known failure of
the original Actions lifecycle step.

```sh
flock --no-fork --wait 60 /tmp/terrasync-lab-tests.lock \
  tests/lab/reconcile-single-process-matrix.sh "$RUN_ID" --direct "" failure ""
```

These commands apply to Nightly and Release. Keep the private run state
across retries and until the cleanup result has been verified.

Nightly and Release set the DXN S3 endpoint and private test bucket through
`LAB_DXN_NIGHTLY_ENDPOINT` and `LAB_DXN_NIGHTLY_BUCKET` repository variables.
The DXN test identity is supplied through `LAB_DXN_NIGHTLY_ACCESS_KEY` and
`LAB_DXN_NIGHTLY_SECRET_KEY` Actions secrets. Its RGW HTTP endpoint must be
reachable from the runner. The matrix cleans up objects and unfinished uploads
under its own DXN prefix and records the configured endpoint and bucket in the evidence.
Each cleanup attempt rechecks bucket versioning before any DXN mutation.
If a transfer cell fails, the matrix records that failure and continues to
collect results. The validator requires every active cell and both run phases
to pass. The v3 `matrix.json` records execution and initial cleanup exit codes
independently. The runner replaces it atomically at phase boundaries. A null
exit code means the corresponding phase has no confirmed result. A backend
marked `unknown` may have received writes or cleanup requests. Treat an
interrupted report as diagnostic evidence only. Nightly and Release attempt
to upload it on failure or cancellation. Use a new run ID for a new attempt so the
original evidence stays available.

`run-source-metadata-guard.py` requires a unique `nightly-source-metadata-guard-*`
prefix already held by a `prepare-run.sh` / `cleanup-run.sh` lifecycle and
`LAB_SOURCE_GUARD_RUN_ID`, `LAB_SSH_KEY` plus root fixture control. It connects a
private TCP relay to the source NFS v4.1 data interface, then runs the ignored
`migration::source_cleanup::real_tests` cases. It independently checks actual server files
and target bytes: unchanged source removal, post-copy source mode changes,
idempotence, recovered disconnect, continuous loss, silent loss and cancellation.
A counting namespace delegates to the real NFS role and requires zero purge calls
when metadata observation fails. The relay affects only its own sockets; no
server, firewall, export or SSH configuration is changed. The caller must always
execute cleanup, including after test failure. This verifies source observation
and purge admission, with the Unix Local target persistence barrier now on that path.
Real local-filesystem persistence tests separately cover stale inode/root bindings,
root rename round trips, file/directory sync failure and cancellation; app tests
check that persistence refusal keeps both copies and reports a typed cause. This is
not power-cut, network-target persistence/ownership, task-wide deadlines,
ClickHouse/callback outages or full migration performance.

Ordinary file-copy requests explicitly opt in to data-mover's owned Direct failure
cleanup. The four `migration::file_copy::transfer_contract_tests` verify removal of created
and overwritten Local bad output, source retention, typed diagnostic preservation,
and metadata-failure data retention and byte accounting. Native coverage adds
eight backend and five engine real-file tests, including cancellation with settled
writers, replacement refusal and publication uncertainty. Only Unix Local implements
the removal role; post-publication data verification, other adapters and generated
streams remain separate work. These functional results do not establish throughput
or RSS parity.


`run-notification-archive-local.py --consumer-recovery` provisions its own Single
and two-replica Cluster ClickHouse pair, fault proxy and HTTP 204 callback. It runs
the actual full/incremental fact consumer through normal writes, recovered faults,
lost committed acknowledgements, persistent disconnect, silent timeout, permission
refusal, cancellation, idle faults and final-batch faults. Queued later batches must
stop after a final failure; the original catalogue must still archive a final
report and expose it through the notification read API. Four complete migration
runs also check that database refusal reaches the final callback instead of a
secondary broadcast-disconnected error. The runner removes its own containers on
exit. This is consumer/notification evidence, not a claim that active storage I/O,
walker initialization and all workers already share cancellation, or that the
migration meets throughput/RSS targets.


The Unix Local protected-purge regression captures source observations, copies the
data, rewrites the source with equal-length bytes and restores mtime. The new source
must remain, and the previous target bytes must remain. A second application test
keeps an unmigrated `.data-mover-other-task` subtree when directory purge is refused.
Native tests additionally cover persisted snapshots, missing change evidence,
hidden files/symlinks/subtrees, idempotence and normal child cleanup. Callback-outbox
tests check concrete ctime, nonempty-directory and injected read-only refusal causes;
the read-only callback case is diagnostic injection, not a real read-only mount.
No claim of concurrent-writer exclusion, atomic compare-and-unlink, power-cut or
network-mount certification follows from these tests.


`run-notification-archive-local.py --copy-execution` exercises the task-owned database
scope through actual incremental comparison workers and both consumer phases. Twelve
Single/Cluster attempts cover comparison disconnect, lost read response, recovered
silent timeout, persistent timeout and permission refusal. Each starts with a normal
one-file full copy, which also catches excessive nested async-poll stack usage without
raising the test stack. Fault timing starts at the first affected comparison request;
whole-run time includes preparation and reporting. The runner independently checks
24 final HTTP 204 summaries, original failure causes, recovered counts and preserved
source/previous target. This does not certify active storage-I/O cancellation or a
whole-task deadline with large files or stalled backend initialization.


`run-notification-archive-local.py --copy-data-cancel` interrupts the task-owned
ClickHouse data/probe path after real Local payload bytes are already written.
The notification archive path stays available; the data path is restored only
after the execution requests query cancellation. Single and two-replica Cluster,
full and incremental, Direct and Checkpoint each cover disconnect and silent
requests. The 256 MiB payload is source-throttled; Checkpoint injection waits
until more than the native 64 MiB automatic checkpoint boundary has been written.
The runner checks that failed runs retain the source, Direct removes its owned
partial output, and Checkpoint reruns reuse actual bytes rather than merely
leaving a partial file. It also checks HTTP 204 final summaries and error totals.
This covers cancellation propagated from the database execution to ordinary
Local file transfers. It does not certify cancellation of traversal, directory
or metadata operations, backend initialization, rename or remote transfer, nor
storage-network recovery or whole-task throughput and RSS.


The native directory iterator now shares the local copy execution cancellation
signal. Its channel owner can cancel backpressure and explicitly join the adapter,
which waits for native traversal completion. Local producer tests cover a full
128-entry buffer, parent cancellation, completed-but-undelivered buffers, normal
EOF, concurrent join waiters and a typed producer panic. The copy data-cancellation
and comparison suites exercise the actual full/incremental orchestration around
this scope. File-list point-read integration is covered below; initialization remains pending;
these checks do not certify whole-task or storage-network deadlines.


`run-notification-archive-local.py --copy-file-list-cancel` runs the same 16
Single/Cluster full/incremental Direct/Checkpoint failures through file-list
selection, with 8 actual checkpoint resumptions and 32 HTTP 204 final summaries.
File-list point reads use the existing native bounded namespace-observation API;
no data-mover public API was added by this file-list step. The reused
read_source_observation API was introduced earlier in this optimization at native
commit 123cc8f, rather than being an original main API. Their 1000-entry queue participates in the
same cancellation and producer join ownership as directory traversal.
`run-source-metadata-guard.py --file-list`, under the same required owned-prefix
prepare/cleanup lifecycle, provisions four read-only-observed NFS fixtures and
checks flash recovery, sustained disconnect, silent timeout and in-flight
cancellation. Server-side reads independently check all four retained payloads.
The fixture uses a 1 s detection limit and a 3 s recovery budget. The
migration default is 30 s for detection. Validate NFS and ClickHouse failures
separately. See the [file-list measurements](../../docs/archive/validation/lab-2026-11.md#nfs-file-list-recovery)
for the original timing and cleanup results.

## S3 慢合并

- CI 用 `moto[server]==5.1.17` 提供进程内 S3，先运行 `python3 tests/lab/ci_s3_complete.py target/debug/deepsync`。真实 CLI 通过 Direct 上传 12 MiB，Complete 返回响应头后静默 44 秒。另一次写入使用独立前缀，服务端成功后丢弃整个响应，核验发布结果并确认没有重复提交。第三项用同一 CLI 启动 `serve` 与 `sync --remote --resume`，双方沿用默认 `scan.operation_timeout_secs`，验证按文件发布等待状态能覆盖 44 秒静默。此时尚未启动数据库。
- Nightly 和 Release 在 `prepare-run.sh` 后、共享实验室锁内执行 `bash tests/lab/run-s3-complete.sh "$RUN_ID"`。与相邻门禁一样，共享锁最多等待 10800 秒。获锁后单独限制运行时间为 20 分钟，仍受 job 总时限约束。用本轮 NFSv3 目录创建带运行标识的 4 GiB 文件，通过 `sync --resume --enable-integrity-check` 复制到未开启版本控制的 RustFS 桶。检查目标前缀为空后才启用清理，退出时只清理本轮专用前缀，NFS 源由既有 `cleanup-run.sh` 清理。
- 各条路径都通过仅监听回环地址的代理转发真实 SDK 请求。网关成功返回响应头后，代理延迟发送最终 XML（实验室 70 秒）。必须恰好一次 Complete、慢响应连接保留到正文送达、CLI 汇总一份普通文件且无跳过或错误、源文件内容不变、目标大小和 SHA-256 一致且无残留上传。代理按块转发，独立回读不经过代理。仅检查退出码或目标存在会漏掉客户端提前断开后通过目标复核恢复的情况。
- 上述慢响应测试保留源并关闭数据库。CI 另起仅映射到回环地址的临时 ClickHouse 26.3 单机容器，再次执行 `python3 tests/lab/ci_s3_complete.py target/debug/deepsync --clickhouse-port "$port"`，只运行单进程删源验收。本地须使用独占测试实例，允许默认用户建库和删库。脚本为本轮生成随机库名并在退出时删除该库。
- 额外十项测试启用删源，Direct 和 `--resume` 分别覆盖提交后丢完整回复、提交后仅收到 HTTP 200 和空白就断开、提交前断连且旧目标内容不同、上传消失且相同内容旧目标仍在时 HTTP 200 内嵌 InternalError 或缺少 Code 的 Error。核对 `generations_*` 和 `notifications_*` 中的执行身份、代次、状态、提交结果和字节数。前两种应提交、计入 12 MiB 并删除源。其余应失败、计入 0 字节并保留源和旧目标。所有终态要求在途字节为零。扫描性能工作流只比较扫描，不作为迁移性能证据。
