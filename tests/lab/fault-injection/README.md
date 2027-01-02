# Nightly 故障验收

由 .github/workflows/nightly.yml 在专用 deepsync-isolated-lab runner 上串行运行 nightly.py。需要独占网络命名空间、tc 权限、预装 Rust 和带外控制器。禁止把共享 VM 104 或共享集群绑定到该 runner。历史工作区副本只用于查阅旧证据。

清单共 165 个编号，含 12 个正常用例、152 个故障用例、1 个元用例。3 个使用本地引擎，其余 162 个走隔离驱动。coverage.py 只统计 manifest 设计，执行状态看本次 CI 日志和 verdict。缺失驱动返回非零。未部署驱动前不可宣称具备集群验收能力。

## Nightly 手动选择

在 workflow_dispatch 中选择 suite。默认 all 和定时触发保留全套流程。smb-lisa 只向 deepsync-isolated-lab 调度新增 156 项。smb-lisa-preflight 在普通 lab runner 校验这批编号、结构、三种夹具及本机驱动可执行性，不调用驱动，不执行 E2E。缺少驱动时退出码为 2。普通 runner 的检查结果只代表该机器，不能证明隔离 runner 已就绪。

## 查询和运行

在 tests/lab/fault-injection 目录运行以下命令。

```bash
python3 run-fault-case.py --list --keywords phase=scan.incremental,dataset=D6
python3 run-fault-case.py --describe --case FI_PWR-ISYNC_CIFS_LOC-0010
python3 run-fault-case.py --dry-run --case FI_NET-CSCAN_CIFS-0002
python3 run-fault-case.py --run --case FT_STD-FSCAN_CIFS-0001
python3 coverage.py --json
python3 -m unittest discover
```

[smb-lisa.json](manifest/smb-lisa.json) 保存全部 156 个独立用例。修改 [smb_cases.py](smb_cases.py) 后运行 `python3 smb_cases.py` 并提交两者。编号由阶段、协议和显式序号决定。加载时检查生成结果是否一致，发现字段遗漏、编号漂移或重复即拒绝运行。单例与 nightly.py 共用清单、执行路径和验收逻辑。隔离驱动读 runner 环境配置，CLI 的 --var 仅适用于本地引擎。

## 隔离驱动协议

runner 预置 LISA_FI_DRIVER 可执行文件路径。调用 DRIVER prepare|run|restore WORKDIR，标准输入为同一 JSON 用例，标准输出仅允许 JSON。prepare 只检查目标隔离、独立控制通道和预置自动恢复，返回 isolated=true、watchdog_armed=true。run 执行测试并采集证据。restore 幂等撤销故障、启动全部节点、检查服务及副本健康，返回 healthy=true。控制器必须在 job 取消、主机退出时独立恢复。禁止在输出中包含凭据。所有用例定义通过 manifest 字段传入，驱动按 steps/checks 执行，返回 id、按 verify 命名的 checks 和 multipart 实际命中次数及残留上传列表。

## 数据集和驱动返回值

```bash
python3 -m fixtures.smb_tree build --dir /tmp/fi-example/dataset --datasets D1 D2 D6
python3 -m fixtures.smb_tree verify --dir /tmp/fi-example/dataset --datasets D1 D2 D6
```

新增用例及原有 D2 用例自动在 WORKDIR/dataset 下生成 baseline 和 manifest.json。D2 另有 after 及 changes，驱动先提交 baseline，按 changes 在原源树上变更，再对照 after。D6 与基础树合并。请求中的 dataset_sha256 为清单摘要，驱动独立校验已部署内容后返回该摘要。工作目录随运行结束删除，证据目录保留 dataset.json。

新增用例的 steps 和 checks 使用 kind=driver。按 steps 顺序执行，prepare/run/restore 共享 manifest，run 返回 id、case（原样的 manifest.scenario）、exit_code（恢复后的最终退出码）、dataset_sha256、observed_paths（独立客户端枚举的最终相对路径，含目录）及下文证据。迁移 source_hashes、target_hashes 为相对路径到 SHA-256 的映射。迁移使用 delete_target=false，D2 目标必须保留删除和重命名前的旧路径及原始内容。引擎用 baseline 叠加 after 校验目标，拒绝其他多余文件。缺少驱动时单例退出码为 2，查看 evidence/<run-id>/<case-id>/verdict.json。

## 新矩阵的执行约定

- 每阶段都使用产品内置 smb-rs，记录实际 backend，禁止内核挂载替代。源树包含空文件、空目录、中文、空格、深目录、大文件。迁移增加 SMB 目标及双端组合。增量必须先提交基线，再增删改名、同尺寸覆写。续跑先中断形成非零 checkpoint，随后对恢复轮注入。
- 普通场景不注入。业务网和管理网分别隔离，保留另一路探针和带外通道。单节点逐台覆盖启动前下电、执行节点中途下电、非执行节点中途下电，核对实际角色。整集群须同时离线，再恢复至健康后复跑。启动前下电用例必须记录降级启动轮的 degraded_execution 和 degraded_exit_code。该轮须退出成功，execution、callback 和 CH 终报须对应同一轮。恢复后重跑只用于排查，不能覆盖降级启动失败。硬断电以带外电源状态为准。进程突然消失时由外部观察者取证，不要求死进程发送回调。
- SMB 故障由服务端测试共享或隔离代理制造。临时断连恢复不计错，永久权限、共享、配额、发布失败按指定路径和原因计错。终态失败先收集失败轮，恢复后再核最终结果。
- run 返回字段以 nightly.verify 为准。expected_errors 来自注入计划与独立观察，按执行 ID 和批次去掉重投，callback 来自 HTTP 捕获，ch_report 和 ch_rows 独立查询 CH，expected_rows 根据数据集清单和增量变更生成唯一规范记录，含路径、状态、版本和代次。源目标散列由独立客户端读取。禁用从实际结果反推期望。双进程本地测试不接 CH。

## 真实任务入口

使用 `cargo test --locked -p app --features lab-fault-injection --test scan_resume --test copy_generation_result --no-run` 构建真实任务回调入口。调试版集成测试进程设置 `RUST_MIN_STACK=8388608`，避免增量轮的大型 future 耗尽测试线程栈。

单进程迁移入口每次在 `LAB_COPY_RESULT_JOB_DIR` 下新建独立的 `copy-metadata-*.log`，并向标准错误输出文件位置和元数据告警。即使驱动丢弃成功进程的输出，也可在清理作业目录前按轮次留存该文件。源端无法提供完整数字 UID/GID 而仅复制权限位时，核对其中的路径、源端、目标端及损失类型。该告警不增加 HTTP 或 ClickHouse 终报错误数。增量跳过复制的条目可能没有这条发布告警，不能仅凭空日志断定属主无损。日志含文件路径，按实验数据管理。

Nightly 从本次 checkout 构建两个测试入口，校验精确测试名，通过 LAB_SCAN_CALLBACK_DRIVER 和 LAB_COPY_RESULT_CALLBACK_DRIVER 向隔离驱动传递路径。驱动启动测试进程时应继承 RUST_MIN_STACK。扫描入口为 scan_generation_callback_entrypoint，仅续扫轮设置 LAB_SCAN_CALLBACK_RESUME。迁移入口为 copy_generation_callback_entrypoint，按 start.transfer_mode 显式选择传输方式。checkpoint 设置 LAB_COPY_RESULT_RESUME=1，direct 应移除此变量。增量基线使用和 start 相同的配置。CIFS 续迁需在专属临时目录预检 READ_CONTROL、WRITE_DAC 以及受保护 DACL 写入和读回一致性，不能保持时报告环境不支持。CIFS 目标不支持 Direct，全量和增量也必须使用 Checkpoint。是否执行增量由同一作业是否存在已提交基线决定。只有断点续迁用例要求先形成中断证据。使用每个用例独占的 ClickHouse 数据库和工作目录，禁止跨用例混用固定作业 ID。

## 恢复证据与超时

驱动使用同一观察者的单调时钟，时间字段单位为毫秒。网络故障及断电扫描记录 injected_ms、detected_ms、recovered_or_stopped_ms，后两段分别判定。执行节点断电、整集群断电及 FI_PWR-FSCAN 返回 job_id、execution、resume_ms 和 interruption 对象。对象中 job_id 与恢复轮相同，execution 必须不同，记录 progress、exit_observed、exit_ms、snapshot_ms。扫描另存 delete_detection_started、generation_before、generation_at_snapshot、checkpoint、durable_rows。整集群离线时由外部记录退出，服务恢复后、任务重启前采集快照。S3 驱动返回 run_prefix、list_operation、upload_pages（逐页保留 Prefix、Uploads、IsTruncated、请求及下一页的 KeyMarker 和 UploadIdMarker，空列表显式写 []），必须遍历本轮前缀所有 ListMultipartUploads 页。

双进程使用 cargo build --locked --features lab-fault-injection --bin deepsync。runner 临时监听回环地址，仅向 Sender 设置 LAB_REMOTE_CALLBACK_PORT，实收请求保存为 callback.jsonl。普通构建不读取该变量。缺失恢复终报时验收失败。

## 证据完整性

- 所有扫描 manifest 都必须给出注入、识别和恢复或停止时间。恢复前后的 execution 均为非空字符串。首次扫描确实没有代次时，只有两次独立查询都确认不存在，才允许两个代次字段为 null，同时提供 confirmed_absent_before 和 confirmed_absent_at_snapshot 为 true。查询失败不能声明不存在。
- LiSA 电源场景由带外观察者记录 power_windows，每个受影响节点提供 node、off_ms、on_ms。三节点断电区间必须有共同交集，全部上电后才能复跑。单节点提供 executor_node、probe_ms 和 degraded_write_ok，启动前关机另给 task_started_ms。写入探针和降级启动须落在下电区间。restore 按实际副本检查结果返回 healthy_replica_nodes，要求覆盖 0、1、2。
- ListMultipartUploads 不设 Delimiter，保留原始 CommonPrefixes，出现未展开分组即失败。HTTP 回调按作业、轮次、尝试和序号核验，同序号仅接受完全一致的重投，最后一批必须交付完整终报。
