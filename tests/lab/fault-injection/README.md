# Nightly 故障验收

由 .github/workflows/nightly.yml 在专用 deepsync-isolated-lab runner 上串行运行 nightly.py。需要独占网络命名空间、tc 权限、预装 Rust 和带外控制器。禁止把共享 VM 104 或共享集群绑定到该 runner。历史工作区副本只用于查阅旧证据。

9 个 manifest 中 3 个使用本地引擎，其余 6 个和新增矩阵走隔离驱动。coverage.py 只统计 manifest 设计，执行状态看本次 CI 日志和 verdict。缺失驱动返回非零。未部署驱动前不可宣称具备集群验收能力。

## 隔离驱动协议

runner 预置 LISA_FI_DRIVER 可执行文件路径。调用 DRIVER prepare|run|restore WORKDIR，标准输入为同一 JSON 用例，标准输出仅允许 JSON。prepare 只检查目标隔离、独立控制通道和预置自动恢复，返回 isolated=true、watchdog_armed=true。run 执行测试并采集证据。restore 幂等撤销故障、启动全部节点、检查服务及副本健康，返回 healthy=true。控制器必须在 job 取消、主机退出时独立恢复。禁止在输出中包含凭据。旧 manifest 传入 manifest 字段，驱动按 steps/checks 执行，返回 id、按 verify 命名的 checks 和 multipart 实际命中次数及残留上传列表。

## 新矩阵的执行约定

- 每阶段都使用产品内置 smb-rs，记录实际 backend，禁止内核挂载替代。源树包含空文件、空目录、中文、空格、深目录、大文件。迁移增加 SMB 目标及双端组合。增量必须先提交基线，再增删改名、同尺寸覆写。续跑先中断形成非零 checkpoint，随后对恢复轮注入。
- 普通场景不注入。业务网和管理网分别隔离，保留另一路探针和带外通道。单节点逐台覆盖启动前下电、执行节点中途下电、非执行节点中途下电，核对实际角色。整集群须同时离线，再恢复至健康后复跑。硬断电以带外电源状态为准。进程突然消失时由外部观察者取证，不要求死进程发送回调。
- SMB 故障由服务端测试共享或隔离代理制造。临时断连恢复不计错，永久权限、共享、配额、发布失败按指定路径和原因计错。终态失败先收集失败轮，恢复后再核最终结果。
- run 返回字段以 nightly.verify 为准。expected_errors 来自注入计划与独立观察，按执行 ID 和批次去掉重投，callback 来自 HTTP 捕获，ch_report 和 ch_rows 独立查询 CH，expected_rows 根据数据集清单和增量变更生成唯一规范记录，含路径、状态、版本和代次。源目标散列由独立客户端读取。禁用从实际结果反推期望。双进程本地测试不接 CH。
