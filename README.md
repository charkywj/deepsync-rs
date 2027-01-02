# Rust DeepSync

Rust DeepSync 是一个高性能的文件系统同步和扫描工具，使用Rust语言开发。它提供了强大的文件扫描、过滤和同步功能，支持校验和验证和访问控制列表(ACL)同步。

开发者可从[领域与代码导航](docs/architecture.md)查找任务入口、模块职责和状态边界。

## 功能特性

- **快速文件扫描**：高效地扫描文件系统，支持深度限制和复杂过滤表达式
- **智能文件同步**：安全地在源目录和目标目录之间同步文件
- **增量扫描与同步**：支持增量操作，仅处理上次操作后变化的文件，提高效率
- **校验和验证**：使用Blake3算法进行文件内容校验，确保文件完整性
- **ACL同步**：在Windows系统上支持访问控制列表(ACL)的同步
- **ACE管理**：在Windows系统上支持访问控制条目(ACE)的列表和复制操作
- **强大的过滤能力**：使用灵活的表达式语言过滤和排除文件
- **配置管理**：支持通过配置文件和命令行参数自定义行为
- **多存储协议支持**：支持本地文件系统、NFS v3/v4.1、S3兼容对象存储和SMB/CIFS共享
- **可扩展的Feature支持**：通过 Feature 机制支持 GUI 和性能分析等可选功能

## Feature支持

Rust DeepSync 支持通过Feature机制启用可选功能，您可以在构建时选择启用特定的Feature：

### 可用的Feature

| Feature     | 描述                   | 依赖关系                                          |
| ----------- | ---------------------- | ------------------------------------------------- |
| `basic`     | 基本功能（始终包含）   | -                                                 |
| `remote`    | Sender／Receiver 双进程同步 | `cli/remote` → `app/remote` → `transport/quic` |
| `gui`       | 启用Web GUI管理界面    | `cli/gui` → `web`                                 |
| `profiling` | 启用性能分析支持       | -                                                 |

### 构建时启用Feature

要在构建时启用特定的Feature，请使用`--features`参数：

```bash
# 启用Web GUI管理界面
cargo build --features gui

# 启用所有Feature
cargo build --all-features
```

### 默认Feature

- 运行 `cargo build` 时默认启用 `basic` 和 `remote`，提供 `sync --remote` 与 `serve`。
- 使用 `cargo build --no-default-features` 构建本地 CLI。
- 您可以通过修改`Cargo.toml`文件中的`default`字段来自定义默认启用的Feature

### Feature详细说明

#### `gui` Feature

- **功能**：启用 Web GUI 管理界面，提供基于浏览器的可视化操作平台
- **使用场景**：需要通过图形界面管理端点、创建和监控迁移任务，适合不熟悉命令行或需要直观操作的用户
- **依赖**：需要 `web` crate（Axum + SQLite + rust-embed）
- **前端技术栈**：Vue 3 + Naive UI + Tailwind CSS，前端构建产物会嵌入到最终二进制中
- **命令**：使用 `gui` 子命令启动 Web 服务器
- **注意事项**：首次构建时 `build.rs` 会自动执行 `npm install && npm run build` 构建前端，需要 Node.js 环境

#### 扫描的 ClickHouse 集群模式

GUI 设置中填写集群名称（例如 `clickhouse`）；CLI 的检查点扫描在 `[database.clickhouse]`
配置 `cluster = "clickhouse"` 并使用 `scan --id <job> --resume`。建议使用独立的 `deepsync` 数据库。
数据库须提前通过 `CREATE DATABASE deepsync ON CLUSTER clickhouse` 建好，所有节点的集群和 Keeper 配置须一致。

所有扫描任务共用 `base`，底层为 `base_local` 复制表，逻辑入口为 Distributed 表。
`job_id` 同时用于任务分区、主键前缀和分片路由；不同任务分配到不同分片，同一个任务在归属分片的副本间复制。
增量事件、完成标记、检查点和批次辅助数据也使用共享表并按任务隔离，不再为每个扫描任务创建 base 表。

增量比较按本批路径排序和范围读取 base；只有未命中的 NFS 身份才补查范围外的重命名。
写入同步转发并等待 quorum 确认，数据和事件确认后才保存检查点；不会跳过不可用分片来生成最终报告。
任务清理仅删除该 `job_id` 的分区，保留共享表和其他任务。首次全量只有完整提交后才成为增量基线。

## 示例用法

```bash
# 使用gui Feature构建并启动Web管理界面
cargo run --features gui -- gui --port 8080

```

## 存储协议支持

Rust DeepSync 支持多种存储协议，每种协议都提供了特定的功能和优化：

### 本地文件系统

- 完整支持Windows和Linux平台的本地文件系统操作
- 支持文件和目录的完整元数据获取
- 在Windows系统上支持访问控制列表(ACL)的读取和设置
- 自动处理Windows长路径限制

### NFS v3/v4.1 协议

- 支持通过 NFS v3 和 NFS v4.1 协议访问远程文件系统
- 通过 URL 参数 `version=4.1` 切换协议版本，默认使用 v3
- 实现了高效的目录遍历算法，避免栈溢出问题
- 支持通过prefix指定起始扫描路径，限制扫描范围
- 采用连接池管理NFS连接，优化并发性能
- 支持文件和目录的元数据获取
- **NFSv4.1 增强特性**：
  - NFSv4 ACL 读取与同步
  - 扩展属性（xattr，RFC 8276）读取与同步

### SMB/CIFS 共享

- 支持通过 SMB2/3 协议访问 Windows 文件共享（CIFS）
- 支持域用户认证（如 `DOMAIN\username`）
- 支持访问控制列表（ACL）的读取和同步，包括显式 ACE 与继承 ACE 的正确合并
- 实现了高效的并行目录遍历（walkdir_2），采用 Reader 池 + DFS Driver 架构
- 支持文件和目录的完整元数据获取（大小、时间戳、只读属性等）
- 支持大文件的分块流式读写

### S3兼容对象存储

- 支持访问各种S3兼容的对象存储服务
- 实现了高效的并行扫描算法，充分利用并发性能
- 支持通过prefix指定起始扫描路径，限制扫描范围
- 自动处理S3分页查询和错误重试
- Direct 写入和暂存发布的分片合并（CompleteMultipartUpload）允许网关返回 HTTP 200 后静默等待最终 XML，默认总超时 300 秒。同桶分片重命名等采用 SDK 常规操作配置的请求默认 30 秒。流式单 PUT 沿用自己的停滞检查。显式设置正整数 `S3_OPERATION_TIMEOUT` 会同时覆盖两者，慢合并环境请避免沿用过短的全局超时。双进程另受[双方会话时限](#双进程同步与镜像清理)约束。
- 优化了大量小对象的扫描性能
- **对象标签支持**：支持S3对象的标签管理功能，包括：
  - 在扫描结果中包含对象标签（可通过配置禁用）
  - 在同步过程中保留对象标签
- **对象多版本支持**：支持S3存储桶的对象版本控制功能，包括：
  - 自动检测存储桶是否启用版本控制
  - 支持列出对象的所有版本
  - 在同步过程中处理版本化对象

## 安装

### 安装 Rust

在构建项目之前，您需要先安装 Rust 开发环境。请访问以下链接按照官方指引安装 Rust：
[https://rust-lang.org/zh-CN/tools/install/](https://rust-lang.org/zh-CN/tools/install/)

### 从源码构建

1. 确保已安装 Rust 和 Cargo
2. 克隆代码仓库
   ```bash
   # 克隆 DeepSync 仓库
   git clone https://github.com/JayTsu-sh/deepsync-rs.git
   cd deepsync-rs
   ```
3. 构建项目
    ```bash
    cargo build --release
    ```
 4. 可执行文件将位于：
    - Windows: `target/release/deepsync.exe`
    - Linux: `target/release/deepsync`

## License 授权

DeepSync 使用离线 license 授权系统。首次使用前需要获取并激活 license 文件。

### 获取 License

从管理员处获取 `license.json` 文件。

### 部署 License

将 `license.json` 放置在以下位置之一（按优先级排序）：

1. **CLI 参数指定**：`deepsync --license /path/to/license.json scan ...`
2. **配置文件指定**：在 TOML 配置文件中设置 `[license] path = "/path/to/license.json"`
3. **可执行文件同目录**：将 `license.json` 放在 deepsync 二进制文件旁边
4. **当前工作目录**：将 `license.json` 放在运行命令的目录下

### 激活 License

首次使用前，必须在目标机器上执行激活：

```bash
deepsync activate --license /path/to/license.json
```

成功输出：
```
License activated successfully.
```

**重要提示**：
- License 有**激活有效期**，签发后必须在规定时间内完成激活。如看到 `Activation window expired` 提示，说明激活有效期已过，需联系管理员重新签发。
- 激活后 `license.json` 文件会被更新（写入机器绑定信息），**请勿手动修改此文件**。

### 正常使用

激活后，正常使用 deepsync 命令即可，程序启动时会自动验证 license。

### 常见问题

| 错误信息 | 原因及解决方法 |
|---------|--------------|
| `License file not found` | License 文件未找到。检查文件路径是否正确。 |
| `License not activated` | License 尚未激活。执行 `deepsync activate --license /path/to/license.json` 完成激活。 |
| `Activation window expired` | 激活有效期已过。需联系管理员重新签发 license。 |
| `License verification failed` | License 验证失败。可能原因：license 已过期、机器硬件更换、文件被篡改、系统时间异常。请联系管理员获取新的 license。 |

## 命令行用法

Rust DeepSync 提供了以下主要子命令：`scan`、`sync`、`integrity-check`、`rm`、`config`、`gui`（需要 gui Feature）和 `ace`（仅Windows可用）。

### 基本语法

```bash
deepsync [OPTIONS] <COMMAND>
```

### 配置优先级

```
CLI 命令行参数 > -c 配置文件 > 内置默认配置
```

部分参数（如 `--qos`、`--enable-integrity-check`、`--depth` 等）既可通过命令行指定，也可在配置文件中设置默认值。命令行参数始终具有最高优先级。

### 全局选项

```
-c, --config <FILE>          自定义配置文件路径（TOML格式），文件中的设置覆盖内置默认值，命令行参数覆盖两者
-l, --log-level <LOG_LEVEL>  日志级别 (trace, debug, info, warn, error)
    --json                   启用 JSON 结构化日志（输出到 logs/app.json.log）
```

### 存储协议路径格式

**本地文件系统**：直接使用本地路径，如 `C:\path\to\dir` 或 `/path/to/dir`

**NFS v3**：使用 `nfs://server:port/export/path:/prefix?uid=1000&gid=1000` 格式，如 `nfs://fileserver:2049/data:/prefix` 或 `nfs://fileserver:2049/data?uid=1000&gid=1000`
- 支持查询参数：`uid`（用户ID）、`gid`（组ID）

**NFS v4.1**：在 NFS URL 基础上添加 `version=4.1` 参数，如 `nfs://fileserver/export/path?version=4.1` 或 `nfs://fileserver/export/path:/prefix?uid=1000&gid=1000&version=4.1`
- 支持 NFSv4 ACL 
- 扩展属性（xattr）同步

*注意*：如果查询中包含&符号，整个路径需要用引号括起来，如 `”nfs://fileserver:2049/data:/prefix?uid=1000&gid=1000&version=4.1”`

**SMB/CIFS 共享**：使用 `smb://user:password@host[:port]/share[/sub/path]` 格式
- 默认端口为 445
- 用户名和密码支持 URL 编码
- **域用户注意**：域名与用户名之间的反斜杠 `\` 必须使用 `%5C` 编码。例如域用户 `DOMAIN\jay.xu` 应写为 `DOMAIN%5Cjay.xu`
- 密码中的特殊字符（如 `@`、`:`、`/`）也需要 URL 编码（分别为 `%40`、`%3A`、`%2F`）
- 示例：`smb://DOMAIN%5Cjay.xu:MyP%40ssword@fileserver/ShareName/sub/path`

**S3兼容对象存储**：使用 `s3://access_key:secret_key@bucket.host:port/prefix` 或 `s3+https://access_key:secret_key@bucket.host:port/prefix` 格式
- `s3://` 默认为HTTP协议
- `s3+https://` 明确使用HTTPS协议
- StorageGRID / DXN / ONTAP 使用查询参数 `?compat=sg` / `?compat=dxn` / `?compat=ontap`；HCP 使用标准 S3。
- HTTPS 默认验证服务端证书；自签名服务可配置信任 CA，或显式使用 `?tls_verify=false`。
- 已移除 `s3+http://`、`s3+sg://`、`s3+dxn://`、`s3+hcp://` 等旧 scheme。
- bucket 是对象桶名，host是主机名，port是端口号，prefix是可选的前缀路径。
- 示例：`s3://AKIAIOSFODNN7EXAMPLE:wJalrXUtnFEMI/K7MDENG/bucket.example.com:9000/data`

### 子命令详解

#### ace - Windows访问控制条目(ACE)操作（仅Windows可用）

在Windows系统上提供访问控制条目(ACE)的管理功能，包括列出和复制ACE。

**用法：**
```bash
deepsync ace [OPTIONS] <SUBCOMMAND>
```

**子命令：**
```
list    列出文件或目录的访问控制条目(ACE)
copy    从源路径复制ACE到目标路径
```

**list子命令选项：**
```
<path>                         要扫描的目录或文件路径

-i, --id <ID>                  作业ID（用于跟踪）
-d, --depth <DEPTH>            扫描深度级别（0表示无限深度）[默认: 0]
-o, --owner <OWNER>            用于过滤ACE的所有者名称
-m, --match <EXPRESSION>       用于匹配文件/目录的过滤表达式
-e, --exclude <EXPRESSION>     用于排除文件/目录的过滤表达式
    --include-inherited        包含继承的ACE（默认为false）
```

**copy子命令选项：**
```
<source_path>                  源文件或目录路径
<target_path>                  目标文件或目录路径

-i, --id <ID>                  作业ID（用于跟踪）
-d, --depth <DEPTH>            扫描深度级别（0表示无限深度）[默认: 0]
-m, --match <EXPRESSION>       用于匹配文件/目录的过滤表达式
-e, --exclude <EXPRESSION>     用于排除文件/目录的过滤表达式
```

#### scan - 扫描文件系统

扫描指定路径下的文件和目录，支持本地文件系统、NFS v3/v4.1、S3兼容对象存储和SMB/CIFS共享。

**用法：**
```bash
deepsync scan [OPTIONS] <PATH>
```

**选项：**
```
<path>                   要扫描的目录路径

-i, --id <ID>            扫描作业的唯一标识符（可选）
    --resume            启用检查点并恢复同一作业的未完成扫描；必须显式提供 --id，且启用 ClickHouse
-d, --depth <DEPTH>      扫描深度级别（0表示无限深度）[默认: 0]。也可在配置文件 [scan] depth 中设置
-m, --match <EXPRESSION> 过滤表达式，用于匹配文件/目录。也可在配置文件 [scan] match 中设置。示例: 'modified<0.5 and "ntap" in name and type==file'
-e, --exclude <EXPRESSION> 排除表达式，用于排除文件/目录。也可在配置文件 [scan] exclude 中设置。示例: 'name=="target" or name==".git"'
```

**全量、增量与续扫**

启用 ClickHouse 后，扫描从数据库读取轮次。没有已提交基线时执行全量扫描，有基线时新一轮执行增量扫描。
增量扫描重新枚举所选范围，再与基线比较。数据库不可用时停止执行。关闭数据库时仅做流式全量统计。

需要断点续扫时，首次执行和恢复时均使用 `--resume`，保持相同的 `--id`、源路径、深度、过滤条件和标签配置。

```bash
deepsync -c config.toml scan --id archive_scan --resume /mnt/archive
# Ctrl+C 暂停或进程中断后，使用同一命令继续
deepsync -c config.toml scan --id archive_scan --resume /mnt/archive
```

单机将断点保存在 ClickHouse 的 `scan_resume_<job_id>` 表，集群使用按作业隔离的 `scan_resume` 共享表。
断点包含遍历游标、参数指纹、过滤基准秒、工作代次、阶段和累计进度，本机无需另存恢复游标。
生产环境按至少 60 秒的间隔，在完整目录块边界保存检查点。
检查点到来前的结果及增量事件全部确认落库后才推进游标。进程崩溃后，当前目录可能重新列举，
基础记录和增量事件会幂等去重，包括同一 S3 key 的不同版本。
检查点扫描直接把 `Arc<ObservedEntry>` 分发到统计和 ClickHouse 消费者的独立有界队列，
不经过 `EntryEnum` 转换。普通条目只等待各队列接收；队列满时对上游施加背压。
ClickHouse 写入当前批次时，下一批在有界队列中积累；同一路径的观察记录保持源端交付顺序。
检查点屏障等待所有消费者处理完前序数据、数据库确认持久化后，才保存游标及对应累计统计。
必要消费者退出或写入失败会终止执行，保留上次已确认断点。基础表同时保存原生 opaque snapshot。

未完整扫描时不会执行删除检测或提交 generation。首次全量中断后继续同一轮全量，
只有全量完整结束才开始增量；增量中断后继续同一轮增量。

**修改过滤条件后怎样继续**

例如中断前使用 `--match 'modified < 1d'`，恢复时改成 `modified < 7d`，CLI 会拒绝沿用原断点。
否则，在已扫过的目录中，那些上次修改距扫描开始已满 1 天、未满 7 天的文件就会漏掉。

- 继续未完成的扫描时，沿用原命令。即使隔天恢复，`modified < 1d` 仍按这一轮首次启动时的基准秒计算。自动重连后从根目录重试也沿用该基准。
- 想用新条件又保留原断点，可以换一个作业 ID 并加上 `--resume`。
- 沿用原 ID 并省略 `--resume` 会放弃旧断点，从根目录重新扫描，本轮不会保存可续扫断点。
- 已完成的扫描再次启动会重新取时。已提交基线存在时进入新一轮增量扫描。

当前检查点表需要 `filter_time_anchor` 列和版本 2 记录，旧版断点无法直接续扫。固定时间基准只影响过滤判断。源目录在中断期间若有大范围变化，建议从根目录重新扫描。

使用 `tests/lab/verify-scan-resume-completeness.py --help` 查看首次扫描与续扫结果并集的复验方式；
验证报告输出到命令指定的 `--work-dir`，不随代码提交。

#### sync - 同步文件（支持增量同步、支持分布式同步）

在源目录和目标目录之间同步文件，支持在不同存储协议之间进行同步。

**用法：**
```bash
deepsync sync [OPTIONS] [SRC_PATH] [DEST_PATH]
```

**选项：**
```
[SRC_PATH]                      源目录路径（必须提供）
[DEST_PATH]                     目标目录路径（必须提供）

-i, --id <ID>                   同步作业的唯一标识符（可选）
    --enable-integrity-check    启用文件校验和验证 [默认: false]。也可在配置文件 [sync] enable_integrity_check 中设置
    --enable-acl                启用访问控制列表(ACL)同步（仅在Windows上生效） [默认: false]。也可在配置文件 [sync] enable_acl 中设置
-m, --match <EXPRESSION>        过滤表达式，用于匹配文件/目录。也可在配置文件 [scan] match 中设置
-e, --exclude <EXPRESSION>      排除表达式，用于排除文件/目录。也可在配置文件 [scan] exclude 中设置
    --qos <QOS>                 带宽速率限制，如 1GiB/s, 100MiB/s 等。也可在配置文件 [sync] qos 中设置
    --peak-qos-rate <RATE>      峰值QoS速率乘数 [默认: 2.0]。也可在配置文件 [sync] peak_qos_rate 中设置
    --iops <IOPS>               IOPS（每秒IO操作数）限制，如 1000
    --block-size <SIZE>         块大小，如 2MiB, 16MiB 等。也可在配置文件 [sync] block_size 中设置
```

#### 单进程文件清单

单进程 `sync --file-list <FILE>` 在创建目标、开启代次前一次性校验 UTF-8 清单。清单必须是普通文件，不支持命名管道或设备。每行一个相对路径，支持 LF、CRLF 和无末尾换行。保留空格和制表符，跳过空行和首字符为 `#` 的注释。首字符为 `#` 的名字写作 `./#name`。使用 `/` 分隔目录，除 `./#` 前缀中的转义外，禁止绝对路径、空分量、`.`、`..` 和 NUL。

上限为 32 MiB 和 262,144 条路径（含重复项）。相同路径按第一次出现的顺序执行一次。清单内容摘要和执行共用本次读取结果。源端或目标端为 ONTAP NAS 桶时，清单路径和 URL 解码后的桶前缀中每个分量最多 255 字节。普通对象桶不受此分量限制。清单只选择列出的项，不能与过滤、打包或历史目标组合使用。

#### 单进程增量清理

默认保留并报告未匹配的旧目标。源路径改名时，从新源路径复制，保留原目标。只有能保证旧目标自上次发布起至本轮结束始终归本任务独占，才可在已有完整基线的有库增量任务中同时使用 `sync --delete-target --exclusive-target`。独占由操作者保证，程序不会给外部进程加锁。首次全量、清单、打包、过滤或删源任务不支持此清理请求。Web 任务默认保留。

清理前复核根绑定、源路径缺失和当前目标身份。无法确认归属时保留。删除统计仅累计已确认删除，已不存在仅用于确认缺失。删除响应丢失时结果为 `unknown`，任务报告失败。

#### 查看增量复制明细

使用相同作业 ID 再次运行单进程同步时，DeepSync 根据数据库中的复制代次、基线和源端保留策略决定是否执行增量复制。使用进度报告的 `migration.execution_id` 或任务日志中的执行 ID 查询该轮归档明细。

```bash
deepsync -c config.toml copy-changes my_sync <EXECUTION_ID> --limit 50
```

结果包含执行阶段、普通文件按分类及处理结果分组的数量，以及具体路径。修改分为内容变化、仅元数据变化和两者均变化。已识别的重命名保留旧路径和新路径。旧目标缺失后通过复制恢复时显示 `copied`。目标已移动但后续更新失败时，移动和更新分别显示结果。处理失败的新增、修改和重命名保留原分类及原因，成功数以任务报告为准。删除相关行包括文件、目录和软链接，分别显示源端存在性和目标端处理结果。按策略保留目标或执行失败留下尚未核验的范围时，`Target preserved` 行给出保留范围、源端未核验状态和原因。`archive coverage` 显示 `Complete`、`Partial` 或 `Unavailable`，分别表示完整归档、仅返回已归档的部分和归档表缺失。若还有结果，命令会打印下一页的 `--offset`。

**跨协议同步支持：**
Rust DeepSync 支持在不同存储协议之间进行文件同步，包括：
- 本地文件系统 ↔ 本地文件系统
- 本地文件系统 ↔ NFS v3/v4.1
- 本地文件系统 ↔ S3兼容对象存储
- 本地文件系统 ↔ SMB/CIFS
- NFS v3/v4.1 ↔ NFS v3/v4.1
- NFS v3/v4.1 ↔ S3兼容对象存储
- NFS v3/v4.1 ↔ SMB/CIFS
- S3兼容对象存储 ↔ S3兼容对象存储
- SMB/CIFS ↔ SMB/CIFS

**QoS流量控制：**
Rust DeepSync 提供了灵活的QoS（服务质量）流量控制机制，支持带宽限制和IOPS限制两个维度，可以精细管理同步过程中的资源使用：

- **带宽限制（--qos）**：设置同步过程中的平均带宽速率限制，支持多种单位格式，如 `1GiB/s`、`100MiB/s`、`500KB/s` 等
- **峰值速率乘数（--peak-qos-rate）**：设置允许的峰值速率与平均速率的倍数关系，默认值为2.0
- **IOPS限制（--iops）**：设置每秒IO操作数上限，如 `1000`，适用于需要控制存储系统IO压力的场景。IOPS限流允许10%或至少10个操作的突发
- 带宽限制和IOPS限制可以同时启用，两者并行生效，任一达到上限即触发限流
- **适用场景**：
  - 在共享网络环境中避免占用过多带宽
  - 防止对源或目标存储系统造成过大IO压力
  - 实现不同同步任务之间的带宽和IOPS分配

**注意事项：**
- ACL同步功能支持Windows本地文件系统和SMB/CIFS共享之间的同步
- 某些元数据（如访问时间、创建时间）在不同存储系统之间可能无法完全保留
- 跨协议同步时，建议启用校验和验证以确保文件完整性

#### integrity-check - 完整性检查

对源路径和目标路径之间的文件进行完整性校验，支持多 worker 并发执行。

- **完整模式**（默认）：使用Blake3哈希进行逐文件数据校验，同时验证元数据（mtime、uid、gid、mode）。软链接按原始目标值比较，含悬空链接。仅检查源端列出的条目，目标独有项不参与统计。支持该能力的 Linux 本地和原生 NFS 目标使用身份绑定句柄，只修复软链接自身的修改时间和有权限写入的数字属主、属组，保留链接原值和指向对象。其他目标未声明此能力时只报告差异。
- **快速模式**（`--quick`）：跳过数据哈希计算，比较文件元数据：大小（size）、修改时间（mtime）、uid、gid、权限模式（mode），大幅提升校验速度。

并发 worker 数量可通过配置文件 `[integrity_check] concurrency` 设置，默认值为 8。

**用法：**
```bash
deepsync integrity-check [OPTIONS] <SRC_PATH> <DEST_PATH>
```

**选项：**
```
<SRC_PATH>                      源目录路径
<DEST_PATH>                     目标目录路径

-i, --id <ID>                   校验作业的唯一标识符（可选）
    --quick                     快速校验模式：比较文件元数据（size, mtime, uid, gid, mode），不做数据哈希校验 [默认: false]
    --auto-fix                  尝试修复文件及目录的 uid/gid/mode、目录的 mtime 和 受支持目标上软链接自身的 uid/gid/mtime [默认: false]
```

#### rm - 删除远程存储路径

删除指定路径下的所有文件和目录，支持本地文件系统、NFS、S3、SMB/CIFS 等所有存储协议。删除过程实时显示进度（已删除文件数和目录数）。

**用法：**
```bash
deepsync rm <PATH>
```

在 Unix 本地文件系统上，`rm` 会保留路径首尾空白。`"report "` 和 `"report"` 指向不同目录。纯空白路径、含首尾空白、原始控制字符或片段标记 `#` 的存储 URL、含首尾空白的 Windows 路径都会在打开存储前被拒绝。

按 Ctrl+C 后停止调度新的删除并等待已发出的操作收尾。取消或失败时，报告的删除数仅包含已收到成功回执的条目。取消期间可能仍有操作完成，实际删除数可能更高。

**示例：**
```bash
# 删除本地目录
deepsync rm /data/old_backup

# 删除 NFS 路径
deepsync rm "nfs://fileserver/export/data:/old_dir?uid=1000&gid=1000"

# 删除 NFS v4.1 路径
deepsync rm "nfs://fileserver/export/data:/old_dir?version=4.1"

# 删除 S3 前缀下的所有对象
deepsync rm s3://access_key:secret_key@bucket.example.com:9000/old_prefix

# 删除 SMB/CIFS 共享目录
deepsync rm "smb://user:password@fileserver/share/old_dir"
```

#### config - 显示配置

显示当前的应用配置。

**用法：**
```bash
deepsync config
```

#### gui - Web GUI 管理界面（需要 gui Feature）

启动 Web GUI 管理界面，通过浏览器提供可视化的迁移任务管理功能。

**用法：**
```bash
deepsync gui [OPTIONS]
```

**选项：**
```
    --host <HOST>    绑定的主机地址 [默认: 0.0.0.0]
-p, --port <PORT>    监听端口 [默认: 8080]
```

**功能概览：**

- **端点管理**：创建和管理本地文件系统、NFS v3/v4.1、S3 兼容对象存储端点，支持连接测试
- **路径管理**：为每个端点配置子路径，作为迁移任务的源或目标
- **任务管理**：创建扫描、同步、完整性检查任务，支持启动、取消、查看执行历史
- **扫描断点恢复**：扫描默认保存 ClickHouse 检查点，支持取消后继续，以及服务重启后的恢复
- **实时进度**：通过 WebSocket 推送任务执行进度
- **系统配置**：在线查看和修改系统配置项，持久化到 SQLite 数据库

扫描时点击“取消扫描”，后台会完成当前批次的持久化并保留检查点；状态变为“已取消”后，
点击“继续扫描”即可恢复同一个任务。服务正常关闭时会先暂停执行中的任务；异常退出后，
再次启动 GUI 会将未完成扫描恢复为可继续的已取消状态，不会自动重新运行。

继续扫描须保留任务和 ClickHouse 中的扫描数据，并保持源路径、深度和过滤条件一致。
恢复时可能重放部分目录，扫描结果按唯一条目幂等写入。续扫先恢复上次已确认检查点的累计统计，
再按本次实际扫描流实时叠加，可能包含重放；整轮完成后以 ClickHouse 唯一结果和本轮事件汇总校准最终报告，
避免重复计数。已完成任务再次启动时开始新一轮增量扫描；删除任务会删除其检查点。
旧版本未保存检查点的扫描无法补建原位置，需先执行一轮支持检查点的新扫描。

Web 将任务配置保存在 SQLite 中。只调整并发度时可以沿用断点。修改扫描位置、深度或过滤条件后，
下次启动会先清理该任务的旧基线和断点，确认成功后重新全量扫描。要保留旧任务的进度，请另建任务。

**配置优先级（GUI 模式）：**
```
GUI 页面保存的配置（SQLite） > -c 配置文件 > 内置默认值
```

**示例：**
```bash
# 默认启动（0.0.0.0:8080）
deepsync gui

# 自定义端口
deepsync gui --port 9090

# 仅本地访问
deepsync gui --host 127.0.0.1 --port 8080

# 使用自定义配置文件启动
deepsync -c custom.toml gui
```

启动后在浏览器访问 `http://<host>:<port>` 即可使用管理界面。

**架构说明：**

GUI 采用前后端分离架构，前端构建产物通过 `rust-embed` 嵌入到二进制中，无需额外部署前端服务。

| 层        | 技术                                  |
| --------- | ------------------------------------- |
| 后端框架  | Axum 0.8（REST API + WebSocket）      |
| 数据库    | SQLite（通过 sqlx，WAL 模式）         |
| 前端框架  | Vue 3 + TypeScript                    |
| UI 组件库 | Naive UI                              |
| CSS       | Tailwind CSS                          |
| 嵌入方式  | rust-embed 将前端构建产物嵌入二进制   |

**REST API：**

GUI 后端提供以下 REST API，也可通过 curl 等工具直接调用：

```
# 端点管理
GET    /api/v1/endpoints              列表
POST   /api/v1/endpoints              创建
GET    /api/v1/endpoints/:id          详情
PUT    /api/v1/endpoints/:id          更新
DELETE /api/v1/endpoints/:id          删除
POST   /api/v1/endpoints/:id/test     测试连接

# 存储浏览
POST   /api/v1/fs/list-dirs           浏览本地目录
POST   /api/v1/nfs/exports            查询NFS导出列表
POST   /api/v1/s3/buckets             查询S3存储桶列表

# 路径管理
GET    /api/v1/endpoints/:id/paths    列表
POST   /api/v1/endpoints/:id/paths    创建
DELETE /api/v1/paths/:id              删除

# 任务管理
GET    /api/v1/tasks                  列表
POST   /api/v1/tasks                  创建
GET    /api/v1/tasks/:id              详情
PUT    /api/v1/tasks/:id              更新
DELETE /api/v1/tasks/:id              删除
POST   /api/v1/tasks/:id/start        启动
POST   /api/v1/tasks/:id/cancel       取消
GET    /api/v1/tasks/:id/progress     任务进度

# 任务分析
GET    /api/v1/tasks/:id/analytics    扫描结果分析数据

# 执行历史
GET    /api/v1/tasks/:id/executions   执行历史列表
GET    /api/v1/executions/:id         执行详情
DELETE /api/v1/executions/:id         删除执行记录
GET    /api/v1/executions/:id/logs    执行日志（支持按级别过滤和分页）

# 过滤条件
GET    /api/v1/filter-fields          获取过滤字段定义

# 系统配置
GET    /api/v1/config                 获取配置
PUT    /api/v1/config                 更新配置
POST   /api/v1/config/test-clickhouse 测试ClickHouse连接

# WebSocket
GET    /api/v1/ws                     实时进度推送
```

## 过滤表达式语法

### 过滤表达式类型

- **rmatch**：匹配表达式（白名单），只有匹配的文件/目录才会被处理
- **exclude**：排除表达式（黑名单），匹配的文件/目录会被跳过

### 核心功能

- **智能路径深度匹配**：根据路径深度和通配符类型智能决定是否继续扫描子目录
- **通配符支持**：使用glob模式匹配，支持`*`和`**`通配符
- **逻辑运算符**：支持括号、`and`和`or`组合多个条件，优先级为：括号 > `and` > `or`
- **多种过滤条件**：支持文件名、路径、文件类型、修改时间、文件大小

### 比较运算符

| 运算符 | 描述     | 适用文件属性                   |
| ------ | -------- | ------------------------------ |
| `==`   | 等于     | 除modified之外的所有属性       |
| `!=`   | 不等于   | 除size、modified之外的所有属性 |
| `<`    | 小于     | size, modified                 |
| `>`    | 大于     | size, modified                 |
| `<=`   | 小于等于 | size, modified                 |
| `>=`   | 大于等于 | size, modified                 |

### 逻辑运算符

| 运算符 | 描述   | 优先级 |
| ------ | ------ | ------ |
| `and`  | 逻辑与 | 高     |
| `or`   | 逻辑或 | 低     |

### 文件属性

| 属性名     | 描述                         | 示例值                     |
| ---------- | ---------------------------- | -------------------------- |
| `name`     | 文件名（不含路径）           | `file.txt`                 |
| `path`     | 文件完整路径                 | `/data/documents/file.txt` |
| `type`     | 文件类型                     | `file`, `dir`, `symlink`   |
| `size`     | 文件大小（字节）             | `1024`                     |
| `modified` | 最后修改时间（天，小数表示） | `0.5`（12小时）            |

### 通配符匹配规则

过滤表达式中的通配符遵循 Unix shell 风格的 glob 模式：

| 通配符   | 描述                                                  | 示例                                           |
| -------- | ----------------------------------------------------- | ---------------------------------------------- |
| `?`      | 匹配任意单个字符                                      | `test_?` 匹配 `test_a`，不匹配 `test_ab`       |
| `*`      | 匹配任意（可以为空的）字符序列，不跨越路径分隔符      | `*.txt` 匹配 `file.txt`，不匹配 `dir/file.txt` |
| `**`     | 匹配当前目录及任意深度子目录                          | `**/*.log` 匹配任意深度下的 `.log` 文件        |
| `[...]`  | 匹配括号内的任意一个字符，支持范围（按 Unicode 排序） | `[0-9]` 匹配 0-9，`[abc]` 匹配 a、b 或 c       |
| `[!...]` | 匹配括号内字符以外的任意字符（取反）                  | `[!0-9]` 匹配任意非数字字符                    |

**注意事项：**
- `**` 必须作为独立的路径段使用，`**a` 和 `b**` 均为无效模式
- 连续超过两个 `*` 的序列（如 `***`）也是无效的
- 未闭合的方括号 `[` 是无效的
- 元字符 `?`、`*`、`[`、`]` 可以用方括号转义匹配，如 `[?]` 匹配字面量 `?`
- 在字符集中，`]` 紧跟在 `[` 或 `[!` 后面时被视为字符集的一部分，如 `[]]` 匹配 `]`
- `-` 字符放在字符集开头或末尾表示字面量，如 `[abc-]` 匹配 a、b、c 或 `-`

### 智能路径深度匹配规则

过滤系统根据路径深度和通配符类型智能决定扫描行为，这是提高扫描效率的关键机制：

#### 1. 带有 `**` 通配符的路径模式

- **匹配成功时**：不跳过当前条目，继续扫描子目录，子目录不需要再匹配
- **匹配失败时**：跳过当前条目，继续扫描子目录，子目录需要再匹配

示例：
```bash
# 匹配任意深度下的 subdir 开头的目录
path == "**/subdir*"
# 如果当前目录是 a/b/c，会继续扫描子目录，因为可能存在 a/b/c/subdir
```

#### 2. 普通路径模式（无 `**` 通配符）

- **文件路径深度 < 模式深度**：继续扫描子目录，子目录需要匹配
  - 示例：模式为 `a/b/c`，当前路径为 `a`，会继续扫描，可能存在 `a/b/c`

- **文件路径深度 >= 模式深度**：不继续扫描子目录，子目录不需要匹配
  - 示例：模式为 `a/b/c`，当前路径为 `a/b/c`，不会继续扫描子目录

#### 3. 部分路径匹配 vs 全路径匹配

- **部分路径匹配**：路径的前缀匹配模式，但深度不足
  - 行为：继续扫描子目录，子目录需要匹配
  - 示例：模式为 `a/b/c`，当前路径为 `a/b`

- **全路径匹配**：路径完全匹配模式
  - 行为：不跳过当前条目，如果是目录则继续扫描，子目录不需要再匹配
  - 示例：模式为 `a/b/c`，当前路径为 `a/b/c`

#### 4. 匹配表达式（rmatch）的行为

- **匹配成功**：
  - 如果是全路径匹配：不跳过当前条目，如果是目录则继续扫描，子目录不需要再匹配
  - 如果是部分路径匹配：不跳过当前条目，如果是目录则继续扫描，子目录需要再匹配

- **匹配失败**：
  - 如果是全路径扫描（明确路径深度）：跳过当前条目，不继续扫描，子目录不需要再匹配
  - 如果是部分路径扫描：跳过当前条目，如果是目录则继续扫描，子目录需要再匹配

#### 5. 排除表达式（exclude）的行为

- **匹配成功**：
  - 如果是部分路径匹配：跳过当前条目，继续扫描子目录，子目录需要再匹配
  - 如果是全路径匹配：跳过当前条目，不继续扫描子目录，子目录不需要再匹配

- **匹配失败**：不跳过当前条目，继续正常扫描

### 示例表达式

#### 基本匹配

- `modified<0.5` - 匹配最近12小时内修改的文件  
- `type=="file" and size>1024` - 匹配大于1KB的文件  
- `name=="target" and type=="dir"` - 匹配名为"target"的目录  

#### 路径匹配

- `path == "*/dir1/*"` - 匹配dir1目录下的所有文件和子目录  
- `path == "**/subdir*"` - 匹配任意深度下的subdir开头的目录（会继续扫描子目录）
- `path == "*/*/*/*/202501*"` - 匹配特定深度路径（5层）下的2025年1月文件
- `path == "*/HZ"` - 匹配包含/HZ路径段的目录（部分路径匹配，会继续扫描）

#### 文件名匹配

- `name == "project_*"` - 匹配名称以"project_"开头的文件/目录  
- `name == "*.txt"` - 匹配扩展名为.txt的文件  
- `name == "*.log"` - 匹配所有.log文件  
- `name == "file*.txt"` - 匹配file开头的txt文件


#### 组合条件

- `name == "test.txt" or name == "*.log"` - 匹配test.txt文件或所有.log文件  
- `path == "*dir*" and name == "*.txt" and type == "file"` - 匹配目录中所有txt文件  
- `modified<1 and (name == "*.jpg" or name == "*.png")` - 匹配最近24小时内修改的图片文件  
- `name == "test.txt" or (name == "*.log" and (modified < 1 or size > 2048 and modified > 2)) or name == "*.jpg" and modified > 1` - 匹配test.txt文件+最近24小时内修改或大小超过2KB且修改时间超过2天的log文件+最近24小时内修改的jpg文件  


#### 通配符高级用法

- `name == "*doc*txt"` - 匹配名称中包含doc和txt的文件  
- `path == "/**/*.txt"` - 匹配根目录下任意深度的txt文件  
- `path == "**/subdir2/**"` - 匹配包含subdir2的任意深度路径  
- `name == "report_20250[12]*.docx"` - 匹配2025年1-2月的报告文件 

Note: 具体示例可以参见app\tests\test_scan.rs里的相关测试用例。

## 配置文件

Rust DeepSync 使用TOML格式的配置文件。配置优先级为：**CLI 命令行参数 > `-c` 配置文件 > 内置默认配置**。

**默认配置路径：** 程序内置了默认配置，也可以通过 `-c` / `--config` 选项指定自定义配置文件来覆盖默认值。完整的当前配置可以通过 `deepsync config` 命令查看。

**配置文件示例 _config.toml_：** 包含了所有可配置选项的默认值和详细说明。请注意，配置文件中的信息应根据您的实际环境进行配置，特别是数据库连接相关的设置。

部分参数既可通过命令行指定，也可在配置文件中设置默认值，避免每次执行时重复输入。这些参数包括：
- `[scan]` 下的 `depth`、`match`、`exclude`
- `[sync]` 下的 `enable_integrity_check`、`enable_acl`、`qos`、`peak_qos_rate`、`block_size`

Rust DeepSync 使用 ClickHouse 存储扫描和同步状态。

**三分片双副本集群的全量扫描**

默认按任务分片。大型任务可在集群上预先创建独立的空数据库，在已有连接配置中按分片编号添加三个可信入口。
每个入口固定指向对应分片中的一个实例。分片须等权、各有两个副本并启用内部复制，所有实例须使用一致的集群定义。
入口沿用主连接的用户和密码，地址中不能放凭据、参数或额外路径。Web 系统设置的“路径分片”中每行填一个入口。

```toml
[database]
enabled = true
batch_size = 100000

[database.clickhouse]
mode = "cluster"
cluster = "clickhouse"
database = "deepsync_paths"
dsn = "http://shard1:8123"
path_shard_dsns = ["http://shard1:8123", "http://shard2:8123", "http://shard3:8123"]
```

- 主连接必须指向六个副本之一，分片入口按分片顺序直连固定副本。所有节点须共用同一 Keeper 集群。建表中断造成副本缺失时，先恢复副本再重试初始化或清理。
- 首次全量扫描不带 `--resume` 时，每分片两路，每路最多 32,768 条或配置的更小批次。六路均收到双副本确认后才能提交。
- 续扫和增量继续使用原有检查点和批次策略。基线、增量事件、临时批次和临时键按任务和路径分布。任务状态与断点仍按任务保存。
- 同一库的 CLI、Web 和后续任务须保持布局一致。切换时连同数据库名一起切换，新库先重建全量基线。程序会拒绝在不同分片键的扫描表上初始化或清理任务。
- 移除 `path_shard_dsns` 并换回原库可继续使用原有数据。两库之间不会自动同步。已有数据时不要更改分片数量、权重或顺序。

**ClickHouse 远程访问配置：**

ClickHouse 默认仅监听本地回环地址（`127.0.0.1`），如果 Rust DeepSync 与 ClickHouse 不在同一台机器上，需要修改 ClickHouse Server 配置文件以允许远程访问。

编辑 `/etc/clickhouse-server/config.xml`（或 `config.d/` 下的自定义配置文件），取消注释或添加 `<listen_host>` 配置：

```xml
<!-- 监听所有网络接口 -->
<listen_host>::</listen_host>

<!-- 或仅监听指定 IP -->
<!-- <listen_host>0.0.0.0</listen_host> -->
```

修改后重启 ClickHouse Server 使配置生效：

```bash
sudo systemctl restart clickhouse-server
```

如果启用了数据库功能（`[database].enabled = true`），您可以通过相应的客户端工具查看数据库内的信息：
- ClickHouse CLI 客户端使用指南：[https://clickhouse.com/docs/zh/interfaces/cli](https://clickhouse.com/docs/zh/interfaces/cli)

配置示例：

```toml
[log]
max_size = 100           # Maximum size in megabytes of the log file before it gets rotated (default: 100)
max_backups = 10         # Maximum number of old log files to retain (default: 10)
level = "info"           # Log level: "debug", "info", "warn", "error" (default: "info")
enable_json = false      # Enable JSON structured logging to app.json.log (default: false)

[scan]
concurrency = 8          # Concurrency threads for scan operation (default: 8)
include_tags = true      # Include tags of S3 object in scan results 

[sync]
is_source_reserved = true    # 默认保留源。设为 false 会清理本次选中且已通过核验的源项
concurrency = 7              # Concurrency level for migration
# 无库、保留源的受控全量迁移。以下三项均为正整数，超限时任务返回错误。
traversal_budget_bytes = 67108864  # 遍历状态预算，默认 64 MiB
pending_directory_limit = 65536    # 已准备、待收尾的目标目录数
pending_directory_bytes = 33554432 # 待收尾目录的身份和路径预算，默认 32 MiB

[integrity_check]

[database]
enabled = true           # Enable Database integration
type = "clickhouse"      # Only ClickHouse is supported
batch_size = 800000      # Batch size for file entries

[database.clickhouse]
# ClickHouse specific configuration
dsn = "http://10.131.9.20:8123"  # DSN format: http://host:port
dial_timeout = 5
read_timeout = 30
database = "default"
username = "default"
password = ""

```

## 示例用法

### 扫描示例

扫描当前目录，深度限制为3层，并排除git目录：
```bash
deepsync scan --id my_scan --depth 3 . --exclude 'name=="*.git"'
```

扫描D盘，只匹配最近24小时内修改的文本文件：
```bash
deepsync scan --id recent_files D:\ --match 'modified<1 and name == "*.txt"'
```

扫描NFS v3共享目录（带参数）：
```bash
deepsync scan --id nfs_scan --depth 5 nfs://fileserver:/data?uid=1000&gid=1000 --match 'type==file and size>1048576'
```

扫描NFS v4.1共享目录：
```bash
deepsync scan --id nfs4_scan "nfs://fileserver/export/data?version=4.1"
```

扫描S3存储桶中的特定路径（带认证信息）：
```bash
deepsync scan --id s3_scan s3://AKIAIOSFODNN7EXAMPLE:wJalrXUtnFEMI/K7MDENG@bucket.example.com:9000/documents --match 'extension=="pdf"'
```

使用HTTPS协议扫描S3存储桶：
```bash
deepsync scan --id s3_https_scan s3+https://bucket.example.com/data
```

### 同步示例

基本同步操作，从源目录同步到目标目录：
```bash
deepsync sync --id my_sync C:\source D:\backup
```

启用校验和验证和ACL同步：
```bash
deepsync sync --id secure_sync --enable-integrity-check --enable-acl C:\source D:\backup
```

仅同步特定文件类型，排除临时文件：
```bash
deepsync sync --id selective_sync --match 'type==file and (name == "*.jpg" or name == "*.png")' --exclude 'name starts_with "~$"' C:\photos D:\backup_photos
```

从NFS v3同步到本地文件系统（带用户权限）：
```bash
deepsync sync --id nfs_to_local --enable-integrity-check nfs://fileserver:/share/data?uid=1000&gid=1000 D:\nfs_backup
```

从NFS v4.1同步到本地文件系统（启用ACL和xattr同步）：
```bash
deepsync sync --id nfs4_to_local --enable-integrity-check "nfs://fileserver/export/data?version=4.1&uid=1000&gid=1000" /local/backup
```

NFS v4.1到NFS v4.1同步（保留ACL和扩展属性）：
```bash
deepsync sync --id nfs4_sync "nfs://source-server/export/data?version=4.1" "nfs://dest-server/export/data?version=4.1"
```

**NFSv4 属主映射与回读**

单进程和双进程共用以下复制规则。对于支持数字属主的目标，源端提供完整数字身份时仍要求精确保留（`RequireExact`）。当源端明确报告数字属主不可映射（`Unsupported`）、缺少完整的数字身份且另有真实权限位时，复制允许这项已知损失（`AllowKnownLoss`）。这条规则也适用于返回同类事实的其他源端（例如 HDFS）。删源复核仍要求精确保留。

- 若源端提供了真实权限位，但明确无法把属主和属组还原为完整的数字 UID/GID，生成复制计划时会记录源端、目标端、路径与映射损失，不增加错误计数。此时只写入并核验可保留的权限位，不设置 UID/GID。最终属主和属组取决于目标端的创建、继承和发布方式，覆盖文件时可能与原目标文件不同。普通文件去掉 setuid 和 setgid，目录保留用于继承的 setgid。不会把未解析的名称当成 65534。属性读取失败或缺少必要的权限位时仍报错。
- 目标支持数字属主时，移动任务若只能复制权限位，会保留源项并报告属主映射损失，即使文件数据已发布。需要完整保留属主和属组时，启用保留源文件，在空目标中试拷并独立核对两端的实际身份。重跑时跳过的文件不会生成复制计划，不能凭没有告警判断属主已保留。
- 源端有数字 UID/GID 时，支持数字属主的 NFS 目标必须允许设置这些 ID 和权限位，且原生回读结果必须一致。先用迁移账号在空测试目录复制一个代表性文件，检查 NFSv4 GETATTR 的 `owner` 和 `owner_group`。例如，源文件为 `1000:1000` 时，两个属性均返回 `1000` 或 `1000@域名` 即可还原。若服务端把 `65534` 映射为 `pcuser@域名`，即使挂载后的 `stat` 显示 65534，也无法确认原值。URL 的 `uid` 和 `gid` 指定请求身份，不能改写源文件的属主。
- 目标端 NFS 拒绝写入属主或权限位时，检查迁移账号的写权限和匿名用户策略。若提示 `OwnershipMode` 回读不匹配，核对目标权限位和身份映射。源端有完整数字属主时，诊断会列出期望的 UID、GID 和 mode。一次回读只能确认这组属性未通过核验，不能据此断定是哪一个字段不同。
- 看到“数据已发布，但元数据未就绪，禁止删源”或 `data published but metadata application failed` 时，保留源文件和已发布文件。修正配置后重跑原任务，核对终报无错误。启用数据库的单进程任务还需确认代次已提交。双进程任务的逐项错误可能不影响退出码，请检查发送端的 `ERROR STATISTICS` 和错误日志。

双进程普通文件的写入进度按本轮确认发布的新增字节统计。Direct 计入实际写入的补丁字节，Checkpoint 扣除已复用的前缀。仅修复元数据不会增加写入字节。数据发布后若权限核验失败，已发布的字节仍计入进度，该文件仍报错。

如需区分具体字段，在仓库根目录用以下只读命令检查同一个相对路径。使用任务的原生 URL 和相同请求身份。检查根目录时将相对路径替换为 `''`。

```bash
NFS_ROOT="$SOURCE_URL" cargo run --locked -p app --example nfs_ownership -- 'folder/sample'
NFS_ROOT="$TARGET_URL" cargo run --locked -p app --example nfs_ownership -- 'folder/sample'
```

例如源端返回 `UID=65534 GID=65534 mode=0640`，目标端返回 `UID=unknown GID=unknown mode=0640`，表明目标当前权限位一致，但两个数字身份均无法确认。`unknown` 表示未取得该数字值。命令只读取当前 NFS 条目，不能还原失败当时的状态。退出码 0 表示查询完成，仍须逐项比较结果。挂载后的 `stat` 或快速完整性检查通过也不能证明数字映射可逆。

从本地同步到S3存储（带认证信息）：
```bash
deepsync sync --id local_to_s3 --enable-integrity-check C:\documents s3://AKIAIOSFODNN7EXAMPLE:wJalrXUtnFEMI/K7MDENG@bucket.example.com:9000/archives
```

从S3存储同步到NFS共享（使用HTTPS协议）：
```bash
deepsync sync --id s3_to_nfs --enable-integrity-check s3+https://bucket.example.com/backups nfs://fileserver:/share/archives
```

使用QoS带宽限制进行同步：
```bash
deepsync sync --id qos_sync --qos 100MiB/s --peak-qos-rate 1.5 --enable-integrity-check C:\large_files D:\backup
```

上述命令将：
- 设置平均同步速率限制为100MiB/s
- 设置峰值速率乘数为1.5，允许最高速率达到150MiB/s
- 启用文件校验和验证确保数据完整性

使用IOPS限制进行同步（适用于控制存储系统IO压力）：
```bash
deepsync sync --id iops_sync --iops 1000 C:\large_files D:\backup
```

同时启用带宽和IOPS限制：
```bash
deepsync sync --id dual_qos_sync --qos 200MiB/s --iops 5000 C:\large_files D:\backup
```

### 完整性检查示例

使用Blake3哈希进行完整数据校验：
```bash
deepsync integrity-check --id my_check /source /destination
```

快速校验模式比较可用的元数据，跳过内容读取。
```bash
deepsync integrity-check --id my_check --quick /source /destination
```

差异明细在校验过程中逐条输出，结束时按类型汇总。校验时源项已消失或被替换会记为无法核验。只有确认目标缺失才计入缺失数。

自动修复只尝试目标支持的元数据变更，并回读确认。命名所有者或组的差异会列入明细，不会自动转换成数值身份。内容差异仍会保留。
```bash
deepsync integrity-check --id my_check --auto-fix /source /destination
```

跨协议完整性检查（NFS与本地文件系统）：
```bash
deepsync integrity-check --id nfs_check nfs://fileserver:/share/data?uid=1000&gid=1000 /local/backup
```

## 任务（Job）管理

每个扫描、同步或ACE操作任务执行时，Rust DeepSync 会在程序运行目录下的 `jobs` 文件夹中生成对应的任务目录。任务目录具有以下重要作用：

1. **存储任务状态**：任务目录保存任务运行时状态；扫描结果和同步状态存储在 ClickHouse 中。
2. **增量操作依据**：任务目录作为全量操作和增量操作的评判标准。如果job目录已存在并再次执行相同id的任务，则系统会自动视为增量操作。

任务目录的命名规则如下：

- **指定了Job ID的情况**：如果在命令中使用 `--id` 参数指定了任务标识符（如前面示例中的 `my_scan`、`secure_sync` 等），则任务目录名将直接使用该标识符。
- **未指定Job ID的情况**：如果没有指定任务标识符，程序会自动生成包含任务类型和时间戳信息的任务目录名，格式为`[任务类型]_[YYYYMMDD_HHMMSS]`（例如`scan_20251009_144534`、`replicate_20251009_143744`或`scan_ace_20251009_145000`），确保唯一性。


## 日志与调用链追踪

Rust DeepSync 使用 [tracing](https://docs.rs/tracing) 提供分层日志和调用链追踪能力。

### 日志文件

| 文件 | 格式 | 说明 |
|------|------|------|
| `logs/app.log` | compact 文本 | 全量日志（级别由配置控制），人眼友好 |
| `logs/error.log` | compact 文本 | 仅 ERROR 级别，快速定位问题 |
| `logs/app.json.log` | JSON 结构化 | 可选，启用后供 jq / ELK / Loki 等工具做结构化查询 |

所有日志文件支持按大小和时间自动轮转（配置 `max_size` 和 `max_backups`）。

### 启用 JSON 结构化日志

通过配置文件或命令行启用：

```toml
# config.toml
[log]
enable_json = true
```

```bash
# 或通过命令行参数
deepsync --json sync --id my_sync /src /dest
```

### Span 层级结构

每条日志事件都带有完整的 span 上下文，形成调用链：

```
sync{job_id, src, dest}                        ← 顶层任务
  └─ receiver_worker{recv_id=3}                ← worker 级别
       └─ process_entry{path="data/file.csv"}  ← 条目级别
            └─ ERROR: Failed to copy ...       ← 日志事件
```

### JSON 日志格式

启用 `enable_json` 后，`app.json.log` 中每行一条 JSON 记录：

```json
{
  "timestamp": "2026-04-02T10:15:32.123456Z",
  "level": "ERROR",
  "fields": {
    "message": "Error creating directory"
  },
  "target": "app::sync",
  "filename": "app/src/sync.rs",
  "line_number": 480,
  "spans": [
    {"name": "sync", "job_id": "my_job", "src": "nfs://server/export", "dest": "s3://bucket"},
    {"name": "receiver_worker", "recv_id": 3},
    {"name": "process_entry", "path": "data/reports/2026"}
  ]
}
```

### 使用 jq 分析 JSON 日志

```bash
# 查找某个文件的所有日志（完整调用链）
cat logs/app.json.log | jq 'select(.spans[]? | .path? == "data/report.csv")'

# 查看所有 ERROR 及其调用链
cat logs/app.json.log | jq 'select(.level == "ERROR") | {time: .timestamp, msg: .fields.message, spans: .spans}'

# 统计各 worker 的错误数
cat logs/app.json.log | jq -r 'select(.level == "ERROR") | .spans[] | select(.recv_id?) | .recv_id' | sort | uniq -c

# 按 job_id 过滤
cat logs/app.json.log | jq 'select(.spans[]? | .job_id? == "my_job")'

# 查看某个 worker 处理了哪些文件
cat logs/app.json.log | jq 'select(.spans[]? | .recv_id? == 3) | .spans[] | select(.path?) | .path' | sort -u

# 只看拷贝失败的条目路径
cat logs/app.json.log | jq -r 'select(.level == "ERROR") | .spans[] | select(.path?) | .path' | sort -u

# 按时间范围过滤（示例：10:15 到 10:20 之间的错误）
cat logs/app.json.log | jq 'select(.level == "ERROR" and .timestamp >= "2026-04-02T10:15" and .timestamp < "2026-04-02T10:20")'
```

### 使用 compact 日志快速排查

不启用 JSON 时，也可以用 grep 在 compact 格式日志中追踪：

```bash
# 在 error.log 中找到出错条目
grep "CopyEntry failed" logs/error.log

# 拿到 recv_id 和时间戳，去 app.log 中找同一 worker 的完整上下文
grep "recv_id=3" logs/app.log | grep "10:15:3"
```

### 使用日志分析工具

项目提供了 `tools/log_analyzer.py`，可以从海量 trace 日志中自动提取最小有用集合，便于问题分析和定位。

#### 工作原理

1. 提取 app.log（或 app.json.log）前 N 行启动日志，获取任务配置上下文
2. 解析 error.log 中的 ERROR 信息，提取出错的文件路径
3. 在 app 日志中查找该路径的完整追踪链（JSON 模式通过 span 字段精确匹配，文本模式通过路径字符串匹配）
4. 根据追踪链首尾时间戳前后各扩展 5 秒，提取该时间窗口内的所有上下文日志
5. 合并重叠的时间窗口，输出去重后的最小日志集合

#### 基本用法

```bash
# JSON 模式（推荐，需配置 enable_json = true）
python tools/log_analyzer.py --app logs/app.json.log --error logs/error.log -o result.log

# 文本模式（自动检测格式，无需指定）
python tools/log_analyzer.py --app logs/app.log --error logs/error.log -o result.log

# 输出到 stdout
python tools/log_analyzer.py --app logs/app.log --error logs/error.log
```

#### 可选参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--app` | （必填） | app.log 或 app.json.log 文件路径，自动检测格式 |
| `--error` | （必填） | error.log 文件路径 |
| `--output, -o` | stdout | 输出文件路径 |
| `--head` | 300 | 提取日志前 N 行/条启动信息 |
| `--margin` | 5.0 | 时间窗口前后扩展秒数 |

#### 示例

```bash
# 扩大启动日志范围和时间窗口
python tools/log_analyzer.py --app logs/app.json.log --error logs/error.log --head 500 --margin 10 -o result.log

# 从远程服务器拷贝日志后分析
scp server:/opt/deepsync/logs/{app.json.log,error.log} /tmp/
python tools/log_analyzer.py --app /tmp/app.json.log --error /tmp/error.log -o /tmp/result.log
```

#### 输出格式

分析结果包含四个部分：

1. **启动日志** — 前 N 行，包含任务配置、数据库连接等初始化信息
2. **错误摘要** — error.log 中的所有 ERROR 条目
3. **时间窗口上下文** — 每个合并后的时间窗口内的完整日志，标注关联的错误路径和追踪条数
4. **统计信息** — 总行数、输出行数、压缩比

#### JSON 模式 vs 文本模式

| | JSON 模式 | 文本模式 |
|---|---|---|
| 日志文件 | `app.json.log` | `app.log` |
| 追踪链关联 | 通过 span 字段精确匹配 `path` | 通过路径字符串文本搜索 |
| 精确度 | 高（结构化数据） | 中（可能匹配到无关行） |
| 前置条件 | 配置 `enable_json = true` | 无 |

## 注意事项

- 在Windows系统上使用长路径时，程序会自动处理路径长度限制
- ACL同步和ACE管理功能仅在Windows系统上可用
- 对于大型目录结构，建议适当调整`--depth`参数以平衡扫描范围和性能
- 对于大型目录结构，NFS和S3存储可以通过指定prefix来平衡扫描范围和性能
- 增量操作依赖于任务目录的存在，删除任务目录将导致下次操作默认为全量操作

## 支持

如有问题或建议，请联系项目维护者。

### data-mover 0.4 适配说明

依赖版本见 [Cargo.toml](Cargo.toml) 和 [Cargo.lock](Cargo.lock)。
app 通过 data-mover 访问存储，db 负责数据库布局，transport 负责跨进程消息。
恢复进度由目标存储负责。
旧版 TerraSync 的 `.terrasync-part` 文件和本地 offset 记录不能用于恢复新引擎的任务。

#### TerraSync 与 DeepSync 之间切换

**升级和回退都要先停调度，再切换版本。** 禁用定时任务和自动重启，等待现有任务结束，停止原版本的 Web 服务和接收端，确认目标目录已停止写入。新旧版本使用不同的数据库作业锁和 Web 锁，即使任务 ID 相同也不能依赖这些锁跨版本互斥。不要滚动切换或让两个版本并行调度同一批任务。

切换前备份 ClickHouse 库、任务目录、Web SQLite、配置和密钥。升级时使用独立新库和新任务，从全量扫描建立基线。新旧版本的持久化身份和通知批次标识不同，不能跨版本续扫、复用检查点或依赖跨版本去重。

Web 默认库从 `data/terrasync_web.db` 变为 `data/deepsync_web.db`，默认加密密钥也会变化。启动前显式设置 `DEEPSYNC_CRYPTO_KEY`，在新库中重新录入凭据并验证连接。回退时先保存切换后的新增写入，再恢复原版本的程序、配置、数据库、任务目录和密钥。核对新增写入及目标文件，完成对账后再恢复调度。

复用目标目录时，在恢复调度前先禁用 `--delete-target`。远端接收端清理孤儿文件时仅识别本版本的续传后缀。即使使用新库和新任务，另一版本留下的未匹配文件仍可能被删除。

| 切换方向 | 需要检查的临时文件 |
|---|---|
| 升级到 DeepSync | `*.terrasync-part` |
| 回退到 TerraSync | `*.deepsync-part` |

递归检查目标目录，将仍需保留的临时文件备份到清理范围之外并核验。确认只有目标版本在运行后再恢复调度，核对待清理范围后再按需启用目标清理。

#### 远端协议与快照

Sender 和 Receiver 需使用兼容的[远端协议版本](crates/transport/src/message.rs)，当前版本和最低支持版本均为 v20。请在下一次同步前将两端一起升级，混用旧版本会在握手时被拒绝。SMB URL 不再接受
`smb2_only` 查询参数。观察快照解码需要提供对应连接的 `BackendIdentity`；
旧版本快照会返回版本错误，需要重新扫描生成。增量扫描过渡代按路径比较，
不会把旧驱动句柄当作新的中立 identity key。

未知 POSIX mode 在数据库和 wire 投影中保持为空，真实 `000` 权限仍会保留。
文件元数据由传输引擎在发布前协商应用；目录及仅属性更新按目标存储能力处理。
复制到 HDFS 时跳过目标根目录自身的元数据设置。文件和子目录继续按目标能力处理。
真实环境可使用 `tests/lab/run-e2e.sh`、`tests/lab/hdfs_lab.py` 和完整性专项脚本复验，
验证报告保留在本地测试目录。

### 复制时保留源或清理源

CLI 的 `[sync].is_source_reserved` 默认为 `true`，保留源文件。设为 `false` 表示移动，要求单进程、启用 ClickHouse 且未开启打包。无库删源、打包移动和双进程删源都会被拒绝。此配置与目标覆盖及 `--delete-target` 分开处理。

移动时逐项核验目标和源。普通文件缺少本轮数据发布凭据时（例如增量跳过或仅更新属性），即使未开启完整性校验，也会在删源前读取两端内容进行比对。比对失败会保留源并报告错误。回读内容或链接原值可能改变访问时间，因此普通文件和软链接删源前不比较目标访问时间，仍核对修改时间和其他必要属性。软链接还须逐字节核对原值。部分源项可在整个任务结束前删除，任务失败或取消后，已删除的源项不会自动恢复。目录仅在空时删除。

### 双进程同步与镜像清理

`sync --remote` 和 `serve` 均忽略全局数据库配置，不连接或读写任何数据库。任务互斥和检查点使用本地文件。配置 HTTP 回调时由发送端直接投递。发送端的 `remote_checkpoint.jsonl` 仅供诊断，重跑时仍会重新比较源和目标。

对于慢合并的 S3 目标，发送端和接收端的 `[scan].operation_timeout_secs` 默认均为 30 秒。等待最后一个文件发布时，重复报告相同的字节数不会延长会话。若合并可能静默 44 至 70 秒，可在两端的本次任务配置中将该值设为 `90`，并给校验和收尾留出足够时间。该值也影响扫描和会话故障的检测速度。仅调整 S3 请求时限不能延长会话。

接收端默认保留并报告旧目标。需要清理时，发送端启用 `sync --remote … --delete-target`，接收端同时启用 `serve --exclusive-target`。双方须用 `--token` 配置相同的非空令牌，纯空白值无效。只有能保证整个会话期间没有其他写入者修改目标时，才可声明独占。该选项不会给外部进程加锁。
双进程不支持 `--file-list`。镜像清理与 `--match`、`--exclude` 互斥，包括配置文件引入的过滤条件。

接收端等待完整清单、全部请求及落盘结果。任一文件传输最终失败时，本轮不开始清理。
重试后成功的文件按成功处理。逐项错误仍可能对应退出码 0，请检查终态报表。
清理限制不阻止正常复制更新同名目标，已发布的修改也不会回滚。

清理前逐项向发送端确认源路径缺失，单次复核最多等待 30 秒。目标端使用已观察到的身份删除单项，
子项先于空目录。缺乏稳定身份、版本历史或目录标记缺少独立证明时保留并报告。
候选上限为 65,536 项和 32 MiB 编码快照总量，任一超限均停止本轮清理并报错。
每个会话另限 65,536 个待处理目录。清单快照、待复核软链接等有独立的[容量限制](docs/specs/2026-12-15-task-safety-and-recovery.md)。两端之间没有原子快照，执行镜像期间应避免并发修改源和目标。

### sync 文件写入模式

| 参数 | data-mover 策略 | 行为 |
|------|----------------|------|
| `--resume` | Checkpointed | 保留目标端有效的文件传输检查点；小文件可能按上游门槛省略检查点，不恢复扫描位置 |
| 未启用 `--resume` | Direct | 直接写最终目标；失败可能留下部分内容 |

CLI 与 Web 共用同一规则；Web 的“文件断点续传”默认关闭，可在任务创建和编辑时保存。
`--in-place`、`--no-resume` 及产品 Atomic 模式已移除。模式贯穿全量、增量及 rename 后的内容重拷贝，
后端能力不足时明确报错，不自动降级。快速／全量校验独立选择，不改变传输模式。

双进程 `--remote` 会把模式传给 Receiver。当前 Direct 稀疏补丁支持 Unix Local 目标；
其他 backend 必须实现上游的 `supports_sparse_patch`/`patch_direct`，否则明确报错，可选择支持续传的目标。
单进程 NFS／CIFS Direct 能力仍待补齐，不应通过 Atomic 静默替代。
`--packaged` 显式使用 Direct，生成的 tar 流不支持 `--resume`；Unix Local 和 S3 已验证目标与清单源项的
别名保护，避免覆盖源文件或对象。打包移动仍需逐项清单校验，当前明确拒绝。
最终失败数据的受保护清理尚待补齐；本次模式整理不表示该清理或完整迁移性能验收已经完成。

已有完整目标后的 Direct delta 会先消费所有 basis 引用，只暂存不同区间，校验完整输入和
basis 版本后才原地改写。相同位置的 Match 不写入，连续引用合并读取；重复块优先选择
同位置引用。增长、缩短、移动和重叠引用均按最终输出区间处理。补丁实际写入字节数会记入日志。
输入暂存和 backend 文件句柄均由 data-mover 持有，Unix 输入暂存立即 unlink，进程中断不会留下 spool。
网络接收阶段中断不改旧目标；应用补丁期间失败可能留下部分更新，重跑时须重新生成 basis 签名。
Direct 不提供回滚或其他进程并发写隔离保证。

Direct 默认不受原有 512MiB delta 门槛限制；显式 `--delta-size-threshold` 仍有效。
Checkpoint 保留原默认门槛。源文件或旧目标超过生效门槛时改传整文件。
接收端按源文件大小选块长，将源块数的两倍限制在 65,536 至 262,144 之间作为签名数量上限。
旧目标所需签名超限时也改传整文件。delta 的网络传输只包括变化字节及未变块引用，但签名和完整校验
仍可能读取整文件。Checkpoint 保留目标端前缀；当前双进程 wire 重跑会重放数据或 delta token
计算完整摘要，不代表网络字节级续传。

可以用 `tests/lab/verify-direct-delta.py --binary /path/to/deepsync --work-dir /tmp/direct-delta`
复验真实 QUIC 的 20GiB/10MiB 场景。脚本使用稀疏 fixture，校验 SHA-256、inode 和后端实际写入量；
时间结果受缓存和稀疏文件影响，不作为物理磁盘性能结论。
