# 异步提交与批量等待

当多个事务互不依赖时，同一个生产者可以在第一笔还没刷盘时继续提交下一笔。每个 Batch 仍独立验证、写入 Commit Record 和发布。等待组只合并等待与唤醒，不提供跨 Batch 原子性。要么全部生效、要么全部放弃的修改应放在同一 Batch。

最后一次写入已知时，可以用 [rs_put_commit_async](put-commit.md) 一次提交最后一条记录和整个 Batch。可和 rs_commit_async 共用同一等待组。

## 使用约定

1. 用 `rs_commit_group_create(store, capacity, &group)` 建立单库、单调用者的定长等待组。可在不同线程间转交所有权，禁止并发操作同一组。多个组可以并用。该组一次分配并计入 memory_limit。
2. 对每个已准备的 Batch 调用 `rs_commit_async(batch, group)`。成功表示入队，调用者立即放弃 Batch 句柄。通道空间不足时仍会等待。等待组满时立即返回 RS_BUSY，跨库返回 RS_INVALID。所有入队失败均保留 Batch，调用者可收取前一组后重试，或调用 rs_abort。rs_begin 仍受同时打开的 Batch 数量限制。
3. 调用 `rs_commit_wait(group, results, capacity, &count)` 收取全部已接收的结果。即使下一笔入队失败，也要收取此前的结果。结果数组太小会返回 RS_SMALL 并报告所需数量，可扩容重试。空组成功返回零条。收取成功后可立即复用组。
4. **逐项检查 result。** wait 返回 RS_OK 只说明结果已复制完毕。结果按本组入队顺序排列，包含原 batch_id、result 和成功时的 commit_seq。其他生产者的提交可以穿插。失败项的 commit_seq 为零。RS_UNKNOWN 表示需要重开核对，不能直接重试。前面已成功的提交仍然有效。
5. 用 `rs_commit_group_destroy(group)` 销毁空组，有未收取结果时返回 RS_BUSY。关闭数据库前先停止所有调用者，收取结果并销毁全部组，否则 rs_close 会返回 RS_BUSY。

等待时机由调用者选择。Writer 不等组满，也不等 wait 调用才发起刷盘。低流量场景应在本轮业务请求处理完时收取已有结果，避免为了凑满容量而推迟返回。需要依赖前一笔结果的写入，先等待并检查该项，或使用条件提交。

## 失败后的关闭顺序

实例进入终止错误状态后，创建新等待组会返回 `RS_IO` 并清空输出句柄。已入队的提交仍要用原组收取结果。用结果中的 `batch_id` 识别提交，旧 Batch 地址可能在刷盘前就已分配给下一笔事务。

关闭前先停止其他调用者，结束手中尚未提交的 Batch，收取结果并销毁所有组。即使 `rs_status` 返回 `RS_IO`，仍可查看 `open_batches` 和 `open_commit_groups`。后者包括空组。两个计数只用于诊断，不能用来判断线程是否已退出。

对有效实例调用 `rs_close`，只有返回 `RS_BUSY` 才能清理遗留句柄后重试。包括 `RS_IO` 在内的其他返回值都表示实例句柄已经释放。

## 模块与同步

[接口层](../src/api/async.c)预留固定槽位，入队前保存 BatchID。Writer 可能在入队函数返回前回收 Batch。请求只持有应答指针，环内描述符大小不变。同步调用继续使用栈上应答。

[Channel](../src/engine/channel.c) 用同一把等待组互斥锁保护完成数和等待目标。提交期间目标为零，提前完成只累加计数。wait 持锁设置本次目标，已全部完成时直接返回，否则只在最后一项完成时通知一次。Writer 和 Flusher 可先后或交错通知，完成顺序不影响结果排列。通知方先保存链表下一项，再递增计数并释放锁，此后不再访问该槽。等待者在持锁确认全部完成后才重置计数和取回结果。

持久化边界仍由 [Publication](publication.md) 和 Flusher 决定。等待组可跨多轮 Writer、多个 fsync。没有新增线程、磁盘记录或常驻后台队列。测试覆盖同组条件冲突、延迟写错误、容量不足、跨越[待发布窗口](commit-window.md)、复用，以及第二次 fsync 失败时第一笔已成功、第二笔返回 RS_UNKNOWN 和重开读回。

## 初版实测

下表使用最初的 128 个待发布槽位。[窗口调整后的对照](commit-window.md)单独记录。

macOS arm64，Snapshot，64 B 随机覆盖写，16 MiB 队列，1 MiB Mapping 缓存，开启 fsync，关闭周期维护。每组七轮随机顺序，独立取中位数。每轮新库，预装和检查点后计时，结束后离线校验、重开逐条比对。[原始 CSV](async-commit.csv) 中 3c88685 为上版，group 为当前版本，深度 0 表示同步。下表均为当前版本。P99 从各自 Begin 前量到整组结果可用，吞吐按记录数统计。

|生产者|每批条数|每次等待前提交数|万条/秒|批 P99 μs|每次同步的提交数|进程平均核数|
|---:|---:|---:|---:|---:|---:|---:|
|1|1|同步|3.02|50|1.00|0.72|
|1|1|8|21.74|58|8.00|0.74|
|1|1|32|46.90|98|22.02|0.93|
|1|1|128|93.19|177|62.06|1.11|
|8|1|同步|9.11|123|2.53|1.66|
|8|1|8|54.85|176|21.11|1.92|
|8|1|32|97.04|340|78.02|1.97|
|32|1|同步|26.85|204|10.57|2.87|
|32|1|8|95.73|416|120.03|2.73|
|8|10|同步|67.50|160|2.43|1.66|
|8|10|8|391.52|240|21.17|2.17|
|8|100|同步|538.65|215|2.66|1.86|
|8|100|8|1112.95|865|14.58|2.79|

32 线程单条同步提交从上版 26.75 万次/秒变为 26.85 万次/秒。8 线程每批 100 条的同步吞吐从 545.58 万条/秒变为 538.65 万条/秒。短跑存在波动。异步收益包含更多在途工作、更大的刷盘组以及更少的唤醒，不能全部归因于减少 signal。深度增大也会提高等待延迟。这里是持续有输入的本机短跑，未包含业务侧等待请求到达的时间。

```sh
make -s writer-matrix WRITER_ARGS="--bytes 64 --batch 1 --threads 1 --depth 0 1 8 32 128 --commits 4096 --mapping-cache-bytes 1048576 --repeat 7"
make -s writer-matrix WRITER_ARGS="--bytes 64 --batch 1 --threads 8 --depth 0 4 8 32 --commits 16384 --mapping-cache-bytes 1048576 --repeat 7"
make -s writer-matrix WRITER_ARGS="--bytes 64 --batch 1 --threads 32 --depth 0 4 8 --commits 32768 --mapping-cache-bytes 1048576 --repeat 7"
make -s writer-matrix WRITER_ARGS="--bytes 64 --batch 10 --threads 8 --depth 0 8 --commits 8192 --mapping-cache-bytes 1048576 --repeat 7"
make -s writer-matrix WRITER_ARGS="--bytes 64 --batch 100 --threads 8 --depth 0 8 --commits 4096 --mapping-cache-bytes 1048576 --repeat 7"
```
