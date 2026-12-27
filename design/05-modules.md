# 05 · 模块边界与状态发布

[公共 API](../include/ridstore.h) 调整了 [rs_stats 统计字段](../docs/blind-writes.md)，应用需重新编译。[磁盘格式](../docs/rc.md)与本轮调整前相同。写入端有三个不同的生命周期。应用操作开放的 Batch，Writer 处理一轮请求并决定同步时机，Commit 持有跨越同步的编码结果和段引用。History 只记录已确定的批次结果。

## 一次提交如何交接

1. [Batch](../src/transaction/batch.c) 持有句柄、写集合、条件集合及临时索引。Put 追加后通过 Segment 取得未提交引用，覆盖或删除时归还前一个引用。
2. [Writer](../src/engine/writer.c) 通过 `rsi_commit_fits` 检查整组容量，必要时先同步或推进检查点。[Publication](../src/engine/publication.c) 跨轮持有提交位置和应答，向 [Flusher](../src/storage/flusher.c) 请求同步。Publication 还负责调度刷盘线程。Writer 空闲时，刷盘线程可[认领完成通知并发布](../docs/publication.md#空闲时由刷盘线程发布)。
3. Batch 把可变数组借给 [Commit](../src/transaction/commit.c)。Commit 在本次调用内排序、按提交顺序校验、预留容量并编码。成功追加后，编码缓冲接管入组的 Put 引用。Batch 回池时只释放仍归它所有的引用，包括搬迁中跳过的副本。Commit 不保留 Batch 指针。
4. 同步期间，状态查询通过 Commit 中的批次号识别仍待发布的提交。同步成功后，Publication 在状态写锁下按序更新 Mapping 和 History，只释放已发布前缀的引用。即使同时收到后续同步失败的通知，也先发布 durable 覆盖的前缀。对剩下的暂存提交只释放引用，返回 RS_UNKNOWN，不能登记为已取消。
5. [History](../src/transaction/history.c) 管理有界终态记录。明确取消和提交前失败由 Batch 记录，发布由 Commit 记录，启动时由 Recovery 根据有效日志重建。离线校验不分配历史表。

## 六个目录与状态所有权

[rs_store](../src/engine/internal.h) 组合各模块状态，并持有目录句柄、配置、共享锁和故障标志。公共函数中，读写和统计入口集中在 api，生命周期、手动维护、批次查询由拥有对应状态的模块直接提供。

| 目录 | 模块与职责 | 边界 |
| --- | --- | --- |
| [base](../src/base/) | codec 管编码和校验，io 管系统调用和时钟，budget 管堆内存 | 分配只借用预算，预算必须活到最后一次释放 |
| [mapping](../src/mapping/) | mapping 管活动表、冻结表与持久根，delta 管扩容与排序，Snapshot、Radix、LSM 编译期三选一 | Radix 和 LSM 共用 runs 和 cache。查询按选定后端直接链接。打开和校验时可把可见地址交给宿主遍历 |
| [storage](../src/storage/) | segment 管段目录、文件头与 pending，segment_cache 管读槽位，retirement 管删除和目录同步，log 负责追加与解析，flusher 合并同步请求，manifest 安装 CURRENT，admission 做空间准入 | index 连接映射和段目录，负责地址校验和跨层查询时的锁交接。段目录和读缓存均不接收整个 store |
| [transaction](../src/transaction/) | allocator 做 ID 预留和 RID 分配，batch 管 BatchID 发放和开放句柄，commit 暂存与发布，history 保存终态 | 每个模块独占对应的批次、组提交或历史容器。提交不负责执行同步 |
| [engine](../src/engine/) | store 管启停，recovery 负责重放和尾部修复，channel 管环形内存、字节背压和应答，writer 处理 FIFO，publication 管待发布提交与应答 | checkpoint 协调冻结与安装，maintenance 调度后台任务，gc 选段并复核引用，relocation 管搬迁批次和内部同步请求 |
| [api](../src/api/) | read 固定读引用，write 组织请求，async 管理等待组，stats 采集统计 | 同步请求借用栈上应答，异步提交借用组内应答，载荷在返回前复制进队列 |

base 和 mapping 可以[单独构建与测试](../docs/mapping-only.md)。storage 和 transaction 中需要协调多个状态的代码可包含组合根，不能调用上层调度逻辑。引擎内部不经 api 回调。增加 Mapping 后端时只需实现[后端契约](../src/mapping/backend.h)，在构建和依赖检查中登记，并运行独立测试和引擎回归。

## 提交、读取与重放

1. Put 可以提前追加。即使字节已经落盘，没有 Commit 的 Put 也不会成为可见版本。BatchID 关联同一批的记录，CommitSeq 表示提交次序。
2. Writer 按整组检查增量表和 Commit 编码缓冲余量。Commit 模块逐个验证条件、预留 Mapping 容量并追加 Commit。[普通写入](../docs/blind-writes.md)不查询旧地址。同组后续条件写能查到前面暂存的有序 Commit，外部读者只查询已发布的 Mapping。
3. v0.4.3 起，正常组提交在[写出尾部和同步期间释放状态锁](../docs/publication.md)。重新持有写锁后按顺序调用 [rsi_mapping_apply](../src/mapping/mapping.c) 应用映射，发布成功再应答。若同步失败，超出最后成功同步位置的暂存提交返回 `RS_UNKNOWN`，实例停止正常读写。调用方需重开并核对业务结果，不能把未知当成回滚。
4. Get 按活动表、冻结表、快照的次序查询。命中地址零表示删除，不能继续向旧层查找。查询错误原样返回。读者固定地址、段末及[共享读描述符](../docs/segments.md)后解锁，读取后归还引用。槽位不足时先释放状态锁，等待后重新解析 RID。即使这时旧段已被移除，先前固定的文件仍可读。
5. 恢复从快照切点开始，验证序号、ID 顺序、地址范围及所引用 Put 的 ID 和 BatchID，再复用同一套预留和应用函数。Get、恢复和回收共用 `rsi_log_frame`。成功且 `span == 0` 表示物理短尾，只有正常打开时的活动段允许截短。封段和离线检查遇到短尾都报告损坏。

## 快照与旧段的生命周期

检查点在锁内固定切点、提交序号和 ID 预留上界，同步日志后将活动表转为冻结表。构建期间释放状态锁，新提交进入新的活动表。公共层排序冻结表。[backend_input](../src/mapping/backend.h) 提供旧版本、冻结表、退役段号、可选工作区和预算分配入口。[持久化后端](../docs/backends.md)负责生成候选版本并同步文件和目录。重新加锁后，将候选版本和最新已发布活动段下界写入 CURRENT。安装失败时保留旧版本的依赖，停止服务，重开时以有效清单为准。安装成功后用一次结构体赋值发布内存状态，再释放旧版本。

回收先跳过开放 Batch 和暂存 Commit 仍然引用的封段。其余段按 Mapping 当前地址判活，搬迁时再次用旧地址做条件提交。从 v0.2.2 起，维护线程按批搬迁。只有内部搬迁批次可以剔除地址已变化的副本，业务批次任一条件冲突仍整批失败。必要时先做检查点让重放切点越过源段。搬迁结束后扫描源段确认没有可见引用，由 GC 复核封段状态和批次占用，再请求排除源段的持久切点，增量文件内被遮蔽的历史地址不计入存活引用，持久切点和零引用共同证明无依赖后才能删除文件。

## 并发约定

- 目录扩容、封段和退役在状态写锁下完成。v0.3.1 用[原子操作](../docs/reads.md)固定缓存命中的槽位。未命中时仍先取状态锁再取缓存互斥锁。归还无需取得状态锁。禁止持缓存互斥锁回取状态锁。

- `maintenance.serial` 串行化手动和后台维护。Writer 因容量触发检查点时通过 `building`、`io_active`、`rsi_commit_count` 和 `thaw` 协调，不依赖维护线程释放串行锁。
- [持久根锁](../docs/reads.md) `root` 保护后端文件和目录的生命周期。Get 和 GC 的持久查询先释放状态锁，再取根读锁。检查点构建成功后先取得根写锁，再取得状态写锁。严禁持状态锁等待根锁。
- 检查点在状态写锁下检查上述三个条件。需要等待时先登记等待者并取得 `control`，再释放状态锁并在 `thaw` 上等待。唤醒方持状态写锁，只有存在等待者时才取得 `control` 并广播。等待者醒来先释放 `control`，再取得状态写锁重新检查。这样可以避免检查与睡眠之间丢失通知。
- `lock` 保护映射发布、段信息和批次内容。`control` 保护队列与条件变量。需要同时持有时先取 `lock` 再取 `control`。Writer 出队后先释放 `control`，再取状态锁。[Begin](../docs/begin.md) 在调用线程上只取注册表锁，只有 BatchID 耗尽才请求 Writer 补充预留。需要同时持有时，注册表锁最后取得，持有它时不等待 I/O 或其他引擎锁。Writer 在状态锁内[归还清理好的句柄](../docs/batch-return.md)，不获取注册表锁。段目录 pending 直接统计开放批次和待发布提交的引用。
- [runtime.h](../src/engine/runtime.h) 中检查点相关的 `_locked` 函数均持写锁进入和返回，中途可能释放锁。调用后必须重新检查依赖的可变状态。

## 后续扩展

同步合并策略由 Flusher 负责，发布时机由 Writer 和 Publication 协调。改变回收收益估算只动 GC。新增记录类型时先定义编码、重放和校验语义，再接入写入端，并补齐重开、短尾、损坏和回收测试。上层对象如何拆分仍由业务决定。

运行 `make check` 检查两套配置和[模块依赖表](../tools/check_modules.py)。跨文件内部函数用 `rsi_` 前缀，模块内函数用 `static`。检查覆盖头文件独立编译、目录依赖、公共符号归属、普通构建中可见的直接函数引用和依赖表中的环。另检查 batches、commits、history、publication、flusher 和终态错误的直接访问。退役顺序与资源保障见[生命周期约定](06-lifecycle.md)。该检查使用源码匹配，锁顺序、别名访问和指针寿命仍需代码审查及并发测试。
