# Writer 多生产者基准

开发版将 rs_defaults().queue_depth 从 128 提高到 1024，保留 16 MiB 载荷上限。目标是减少批量写入期间因请求槽耗尽导致的等待，提高整批吞吐。选择默认值时以 Begin 到 Commit 返回的完整时间为准。若应用在提交前已完成大部分工作，对最后一次 rs_commit 等待特别敏感，可显式设置 128 做对照。

## 复现

```sh
make -s writer-matrix
make -s writer-profile
for m in snapshot radix lsm; do
    make -s MAPPING=$m writer-matrix WRITER_ARGS="--bytes 64 --threads 8 --batch 100 --depth 128 0 --repeat 3 --commits 4096"
done
make -s writer-matrix WRITER_ARGS="--bytes 4096 --work insert overwrite mixed --threads 8 --batch 100 --depth 128 1024 2048 --repeat 3 --mib 128"
make -s writer-profile WRITER_ARGS="--bytes 16 64 256 1024 4096 65536 --threads 1 8 --batch 10 --depth 128 --commits 1024"
```

[驱动](../tools/writer_matrix.py)对参数列表取笛卡尔积，每个组合和每轮都建新库，结束后自动清理。depth 为 0 时取引擎默认值。每组总提交数向上取齐到线程数的倍数，测量载荷受 --mib 限制，默认 64 MiB。单轮都放不下时会报错。预装数据、记录头、映射和额外文件不计入该限制。大值或大批次应先看实际 commits 列，少于 1000 个样本时 P999 就是最大值。

[测试程序](../tests/writer_matrix.c)禁用定时维护，保留真实日志、同步、按需检查点和换段。线程就绪后统一起跑，计时结束后核对提交数、存活数和在途请求，关闭、离线校验、重开并逐条比对最终值。采用三种负载。

- insert 每批同步申请一段连续 RID，再写入并提交。
- overwrite 预先写入并生成检查点。各线程拥有独立的 RID 集合，按固定伪随机排列循环覆盖。每线程使用至多 1024 个键，按完整批次取整，至少一批。测量轮数更少时只预装实际用到的键。
- mixed 在 overwrite 的每批提交后，再读回并核对本批全部记录。读回计入整体吞吐时间，单批延迟截至提交返回。

## 结果

本机 Apple M5 Pro，macOS arm64。下表为 8 线程、64 字节、每批 100 条、每轮 4096 次提交的覆盖写。各列取三轮中位数，左右分别为深度 128 和 1024。[普通构建原始 CSV](writer-matrix.csv) 中对应 long-snapshot、long-radix、long-lsm。

| 后端 | 万 Put/s | 整批 P99 μs | Commit P99 μs | 每组提交数 | 每轮队列等待次数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Snapshot | 153.9 → 262.2 | 1586 → 1117 | 324 → 610 | 1.35 → 2.11 | 21725 → 0 |
| Radix | 152.0 → 254.5 | 1641 → 1170 | 312 → 599 | 1.34 → 2.06 | 21793 → 0 |
| LSM | 156.2 → 267.4 | 1577 → 1064 | 326 → 584 | 1.36 → 2.12 | 21617 → 0 |

队列上限同时计算正在处理和等待处理的请求。128 个槽放不下两组完整的 100 Put 加 Commit。生产者在 Put 期间就可能停下来等上一轮归还内存。扩大上限后，更多调用方能先完成入队，在 Commit 等待 Writer 处理整轮请求。**整批耗时下降，同时 Commit 单独等待变长。** Writer 仍然有数据就取，不增加凑批定时器。

- 单条提交对照 one 中，Snapshot 8 线程从 50656 到 51613 Put/s，两档均未触发队列等待。
- 4k 系列中，8 线程每批 100 条的 4 KiB 新增从 56.8 万到 66.4 万 Put/s，覆盖从 47.4 万到 56.3 万，混合从 27.0 万到 27.4 万。收益与负载相关。
- depth 系列覆盖 1、2、4、8、16、32 个生产者。high 系列扩大到 4096 深度，部分高并发写入继续受益，但部分 Commit 尾延迟明显增加。1024 在常见的 8 线程、每批 100 条下已经消除了槽位等待。
- sizes 系列覆盖 16 B 到 64 KiB。snapshot、radix、lsm 系列用旧深度 128 跑三种负载和每批 1、10、100、1000 条，作为短跑功能与趋势对照。不同系列的预装规模、轮数和数据量有差异，不宜直接横向比较。

默认编译配置下，16 个块原本就各为至少 128 个请求预留描述符空间。两档深度的池分配大小相同。自定义较小 RIDSTORE_MAX_RECORD_SIZE 或 queue_bytes 时，实际分配可能增加，低预算应用应复测 memory_limit。后台 GC 在排队请求超过深度一半时让出，默认阈值也从 64 提到 512。本基准关闭定时维护，未评估这一变化对长期 GC 积压的影响。

## 计数与解释

普通构建链接发布静态库。puts_s、commits_s 和 mib_s 取整个并发窗口，cpu_cores 为进程 CPU 时间除以墙钟时间。put_loop_ns 为生产者填写 RID、版本、调用 Put 和记录预期值的循环耗时除以总 Put 数。batch 和 commit 分别从 Begin 前和 Commit 前计到提交返回。group_sync_pct 包含组提交的日志写出、同步和重新加锁。log_amp 为逻辑日志增长除以业务载荷。

[探针 CSV](writer-profile.csv)单独运行。stages 测两档队列，copy 测不同值长。探针包含计时和字符串匹配开销，也会影响并发调度，只用于定位成本。各阶段按总 Put 数摊销，生产者和 Writer 可并行，不能直接相加当作墙钟时间。

- lock_ns 统计 Put 首次获取队列互斥锁，queue_ns 统计所有请求等待队列空间及重新取得锁的时间。puts_per_drain 以所有非空摘取轮数为分母。
- payload_copies 统计每个 Put 的载荷复制次数，enqueue_copy_ns 和 append_copy_ns 分别对应进入队列和进入日志缓冲。encode_ns 包含 Put 头编码与 CRC32C。admission_ns 统计磁盘空间采样。
- pwrite_ns 和 fsync_ns 包含测量期间引擎内相应系统调用的耗时。per_million 按每百万次 Put 折算，包含 ID 预留、检查点与混合负载读回。write_amp 的分子是成功 pwrite 的实际字节数，不含文件系统内部写放大。

64 B、8 线程、每批 100 条时，深度 128 的探针记录每 Put 平均等待队列空间约 3457 ns，两次载荷复制合计约 43 ns。64 KiB、单线程、每批 10 条时，两次复制合计约 1144 ns，编码约 5714 ns。当前保留两次复制和调用方返回即可复用输入的语义。后续可单独比较大值编码与校验路径。
