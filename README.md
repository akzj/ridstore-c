# ridstore-c

[后续计划与验收标准](docs/roadmap.md) · 全面架构审查已结束，下一阶段准备 v1.0.0-rc.2，随后用 B+ 树样例验证上层接入。

**离线备份标记已升级到 RIDBAK02。** 新工具拒绝 RIDBAK01，请从可信源库重新[创建备份](docs/offline.md)。库文件格式保持不变。

**本轮变更需要重新编译应用。** [实例生命周期与恢复边界](design/06-lifecycle.md)说明了令牌、提交水位、内存预留和故障重试。磁盘格式保持 04。每次重新打开或恢复备份后，请重新读取条件写所需的 Token。旧 Token 在 `rs_expect` 入口返回 `RS_INVALID`，调用方应中止该批次。

[批量写入](docs/putv.md)支持同一 Batch 的多个 Put 一次入队，调用方可以在事务过程中多次使用 rs_putv。

[单条写入与异步提交](docs/put-commit.md)可用 rs_put_commit_async 一次入队，按原有等待组收取结果。

[Batch 句柄回收](docs/batch-return.md)由 Writer 单向归还，Begin 按需批量领取。

[异步提交和批量等待](docs/async-commit.md) 支持连续提交多个独立 Batch，按提交顺序一次收取结果。同步 rs_commit 仍可直接使用。[待发布窗口](docs/commit-window.md)按并发 Batch 数和修改项预算确定，默认容纳 256 次提交。

[普通写入与实测](docs/blind-writes.md) 已改为按提交顺序覆盖。删除后可再次 Put，需要防止并发覆盖时使用 rs_expect。后台 GC 可[独立启停](docs/gc-policy.md)。rs_stats.live_records 已移除，精确计数改用 rs_count_live，请重新编译应用。

**开发版已变更磁盘格式。首次用新版打开旧库前，请先做一致的整库备份。** 普通打开会将同后端的 02、03 升级到 04，旧程序无法直接打开升级后的库。只读校验和离线备份保留原格式。回退须恢复升级前的整库备份。

[换段协议与实测](design/02-log.md#换段与同步)采用固定 92 字节 CURRENT。换段只追加后继标记，常规换段从 5 次同步减为 3 次。

[异步刷盘](docs/publication.md)让 Writer 在 Flusher 执行 fsync 时继续写入。Writer 空闲时，刷盘线程可直接发布 Mapping 并应答提交者。`rs_stats` 新增 `idle_published_batches`，应用需重新编译。文档包含跨轮合并、故障语义和新旧版本实测。

[Channel](docs/channel.md) 使用固定大小的环形内存，按请求实际占用背压。至少 64 KiB 的载荷可以并行复制。Writer 每轮按 FIFO 处理从队首开始已连续就绪的全部请求，批量随积压变化。生产者等待空间时，Writer 可在本轮结束前归还已消费的字节。已删除 queue_depth，应用需重新编译。queue_bytes 默认 16 MiB，包含描述符、载荷和对齐开销。参见[吞吐与延迟对照](docs/writer-matrix.md)。

**v1.0.0-rc.1** 已完成[三后端升级、故障恢复和一亿条规模验证](docs/rc.md)。这是候选版本。升级前请备份并重新编译应用。

RIDStore 是 C17 嵌入式变长记录存储引擎，提供稳定的 64 位 RID、原子批次、组提交、后台检查点和段回收。默认使用 Snapshot，也可在构建时选择 Radix 或整数 LSM。同一数据库须使用匹配的后端重开。

v0.9.9 提供[离线备份、恢复、诊断工具与运行统计](docs/offline.md)。配置和统计结构已扩展，升级时请重新编译应用。

v0.9.8 增加[保留基表的增量归并](docs/backends.md)。含非相邻父代的新库不能用旧版打开。

v0.9.7 增加[可选 Mapping 缓存和 Radix 稀疏叶](docs/backends.md)。新稀疏文件不兼容旧版。

v0.9.6 引入[分级磁盘空间预留](docs/space.md)，扩展配置与统计。

v0.9.5 增加[后台搬迁限速与调度统计](docs/gc-policy.md)。rs_options 和 rs_stats 已扩展，应用需要重新编译。

v0.9.4 缓存[封闭段存活字节](docs/gc-policy.md)，减少重复筛选。

v0.9.3 增加[离散批次索引和段级未提交引用计数](docs/transactions.md)。

v0.9.2 增加[批次状态与不确定提交查询](docs/transactions.md)。

v0.9.1 支持[独立读条件](docs/transactions.md)，可只校验父页并修改叶页。

v0.6.4 [批量校验退役时的克隆快照页](docs/retirement-reads.md)，复用现有的 64 KiB 缓冲区。

[Mapping 持久化结构评估](docs/mapping-layout.md)比较 Go Radix Tree、当前快照和两种分块方案，附可复算的写入量模型。

v0.6.3 新增[段级存活计数与空段回收](docs/live-segments.md)。满足恢复条件的空段只需更新清单，查询存活记录数也无需读快照页。

v0.6.2 支持[尾部删除和旧段退役时复用快照页](docs/reuse.md)，保留完整的退役引用检查。

v0.6.1 优化[快照 Mapping 查询与连续装载](docs/mapping-scale.md)，新增 1 亿条记录的内存预算与查询对照。

v0.6.0 引入[稀疏段目录、清单和有预算的后台回收](docs/sparse.md)。

v0.5.x 无法直接打开 RIDLOG03。当前升级要求见页首。

v0.5.4 新增[稳态负载与写放大测量](docs/steady.md)，记录清单增长和后台回收积压。

v0.5.3 新增[资源耗尽与 I/O 故障注入](docs/faults.md)，检查失败后能否继续写入、关闭与恢复。

v0.5.2 新增[共享 RID 并发验证](docs/concurrent.md)，核对读取可见性、同一令牌的条件提交以及 GC 与写入交错时的结果。

v0.5.1 通过[随机状态机测试](docs/state.md)发现并修复了 GC 搬迁空记录时误报 `RS_NOMEM` 的问题。

v0.5.0 新增[崩溃回放测试](docs/crash.md)，覆盖未同步写入丢失、乱序落盘和恢复中再次崩溃。公共 API 与磁盘格式保持不变。

v0.4.5 修复[快照混入旧页时静默读回旧值的问题](docs/consistency.md)。**新校验从升级后首次成功生成的快照开始生效。** [Begin 在调用线程上领取句柄](docs/begin.md)，仅补充 BatchID 预留时等待 Writer。正常组提交在[写出和同步期间允许读取已发布版本](docs/publication.md)。v0.4.2 优化了[批量写入的磁盘空间检查](docs/space.md)。v0.4.1 新增[批量分配 RID](docs/ranges.md)，已知新增条数时，每批只需一次发号请求。v0.4.0 引入[有界写入队列与混合组提交](docs/channel.md)。**Put、Delete、Expect 成功仅表示入队，请在 Commit 或新增的 rs_batch_wait 检查执行错误。** 读取优化见[小记录读取与并发命中](docs/reads.md)。**从 v0.2 升级时请用新头文件重新编译应用**，rs_options 和 rs_stats 已扩展，v0.4.5 使用快照头的预留字节，兼容旧快照。参见[运行配置与实现边界](docs/v0.2.md)和[基础 API 用法](docs/v0.1.md)。

我们从一个简单的接口出发。应用拿着稳定的 64 位 ID 读写变长字节串，引擎可以在后台移动记录，应用无需更新引用。

B+ 树的节点和独立存放的变长值都可以是普通记录，共用一套 ID 映射。这个选择源于[早期 B+ 树与 Blob 存储的实践](docs/02-wal.md)。

v0.2.5 支持[按页复用快照](docs/incremental.md)，保留公共 API 和磁盘格式。另见[规模测试](docs/scale.md)、[读取基准](docs/v0.2.md#读取基准)和[批量搬迁](docs/v0.2.md#批量搬迁)。

使用 `make mapping-test` 单独验证 Mapping，或用 `make MAPPING=radix mapping-only` 运行[百万条独立查询基准](docs/mapping-only.md)。使用 `make mapping-matrix` 对比[不同访问分布、并发度和缓存预算](docs/mapping-matrix.md)。

修改引擎前先读[模块边界与状态发布](design/05-modules.md)，了解每个模块负责的状态、提交何时可见、旧段何时能删除。

## 构建与运行

```sh
make all
make MAPPING=radix all
make MAPPING=lsm all
make check-backends
make compare-backends
./build/basic "$(mktemp -d)/store"
make check
make consistency
make crash
make state
make concurrent
make concurrent-tsan
make faults
make steady
make sparse
make reuse
make reusebench
make writebench
make writeprofile
make mixedbench
make mixedbench-paced
make mixedprofile
make mixedbench-slow
make readbench
make readprofile
make segmentbench
make sanitize
make tsan
make soak SOAK_SECONDS=120
```

`make check` 运行快照复用、稀疏目录回归、短稳态回归、故障注入、共享 RID 并发验证、随机状态机、崩溃回放、崩溃一致性、混合组提交、双配置测试、软件 CRC32C 回归、批量搬迁、增量检查点测试和模块依赖检查。单独执行 `make check-modules` 需要 Python 3 和 nm。仅构建库无需 Python。

默认产物为 `build/libridstore.a` 和 `build/basic`。其他构建输出到 `build/radix/` 和 `build/lsm/`。应用链接时加 `-pthread`。示例涵盖创建、提交、检查点、离线校验、重开和读回。详见[公共头文件](include/ridstore.h)、[示例](examples/basic.c)和[测试](tests/test.c)。

## 已确定的架构基础

**稳定 ID → Mapping → Segment 内的物理地址。** 数据只追加写入，通过重写 Segment 回收空间。上层持有 ID，记录搬迁无需修改上层引用。

- 单条 Record 必须完整落在一个 Segment 内。剩余空间不足就封段换段，允许段尾留空。
- 单条有效载荷上限 N 可通过 C 宏在编译时自定义。按上层提交的实际长度紧凑追加，不按上层页容量补齐。大对象由业务组合多条普通记录，显式批量删除。
- Segment 同时承担 WAL 职责。Put、Commit 和 Abort 共用一条追加日志，首版不另设事务 WAL 文件。
- 业务更新将新内容追加到新地址，提交后切换 Mapping。删除撤销可见映射。两者都不覆盖原记录。
- Segment 重写将仍然需要的记录追加到新的输出段。搬迁只改变位置，必须保留并发提交的更新和删除。
- 首版遇到仍有待提交引用的段就跳过，继续检查其他段。待提交记录不搬迁，提交地址不重定向。
- 旧段只有在恢复不再依赖它、所有仍需它的引用都已解除后才能回收。

## 首版实现基线

以下四篇记录目标方案。实际实现及其限制见[运行参数](docs/v0.2.md)和[写入约定](docs/channel.md)。

| 文档 | 主要选择 |
| --- | --- |
| [01 · 运行时与接口](design/01-engine.md) | 单写线程、并发读、分段预留 ID、有界队列、组提交 |
| [02 · 存储格式](design/02-log.md) | 32 字节 Put 头、记录级双 CRC32C、每批一条 Commit、清单串行安装 |
| [03 · Mapping 与段重写](design/03-mapping.md) | 活动和冻结增量表、只读有序快照、按旧地址验证搬迁 |
| [04 · 恢复与验证](design/04-recovery.md) | 恢复边界、空间预算、故障注入、分阶段验收 |

[三种后端的实测](docs/backends.md)涵盖局部与分散更新。上线前请按实际 RID 分布、内存上限和检查点频率复测。

## 早期讨论记录

[ID 与地址映射](docs/01-mapping.md) · [多类型 WAL](docs/02-wal.md) · [变长记录](docs/03-record.md) · [提前追加与回收](docs/04-commit.md) · [CommitSeq](docs/05-commit-layout.md) · [Record Header](docs/06-record-header.md)
