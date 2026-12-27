# 离线备份、恢复和诊断

`make all` 构建与静态库使用相同 Mapping 的工具。Snapshot 使用 build/ridstore-tool，Radix 和 LSM 使用 build/radix/ridstore-tool 和 build/lsm/ridstore-tool。操作前关闭源库，选择与源库匹配的构建。示例使用 Snapshot。

```sh
build/ridstore-tool inspect data
build/ridstore-tool verify data
build/ridstore-tool backup data backup-01
build/ridstore-tool verify backup-01
build/ridstore-tool restore backup-01 restored
build/ridstore-tool verify restored
```

工具从打开源库到完成校验或发布目标，始终持有源目录独占锁，源文件只读。若应用已打开源库，工具返回 RS_BUSY。正常的写入、检查点和 GC 因此不会与备份交错。宿主仍须禁止绕过目录锁修改文件。inspect 与 verify 都执行全量校验，输出后端、Mapping 代号、提交和覆盖序号、段数、映射页数、文件数、字节数与 fnv1a64。退出码 0 表示成功，1 表示操作失败，2 表示用法错误。失败时打印的 rs_result 对应公共头文件。工具不修复损坏的库或截断尾部。

备份复制已验证的 CURRENT、恢复识别的段和检查点依赖的映射文件，排除尚未发布的候选段。读取旧格式源库时不触发升级。rs_verify 只验证存储格式，检查 BACKUP 请用工具。常规 rs_open 拒绝直接打开带 BACKUP 的目录。

## 备份身份与内容校验

新版工具拒绝旧的 RIDBAK01 标记，返回 RS_INCOMPATIBLE。请从可信源库重新备份。旧版使用 CRC32C 再次校验带有 CRC32C 尾码的内容时，可能得到与原文无关的固定值。例如两条分支在同一位置写入各自带 CRC32C 的等长业务页，互换段后仍可能通过旧校验。

RIDBAK02 标记共 48 字节，依次存放 8 字节版本串、文件数、总字节数、FNV-1a 64 位校验值和 16 字节库 UUID。三个整数均为 64 位小端。BACKUP 自身不参与统计。按 CURRENT、段号递增的 Segment、后端引用顺序的 Mapping 文件依次计算校验值。每个文件依次输入以零结尾的文件名、64 位小端文件长度和文件全部字节。

恢复时先核对源备份标记，再独立打开并重读临时库，比对成功后才发布。校验用于发现意外损坏和文件混用，不提供防伪或防回滚保证。来自另一条分支的完整自洽备份也能通过验证，调用方仍须核对备份来源。

## 发布与恢复

目标父目录必须存在，目标本身不能存在，也不能在源目录内。工具同步复制文件和临时目录，重读临时库并比对，再通过 macOS 或 Linux 的排他重命名发布并同步父目录。父目录同步失败返回 RS_UNKNOWN，此时先验证目标。进程意外退出可能留下同级的 .tmp.XXXXXX 临时目录。不要将其当成已发布备份。

恢复保留库 UUID、RID 和批次号。打开恢复副本会生成新的实例标识，恢复前的 Token 不能用于条件提交。[最低提交序号](../design/06-lifecycle.md)只适用于同一条历史。用于灾难恢复，避免原库和恢复副本同时写入。只支持离线全量备份，不跨后端转换，也不提供增量备份。

## 运行统计

应用从 rs_status 取得进程内计数。synced_batches / sync_groups 给出平均组大小。idle_published_batches 是其中由刷盘线程直接发布的批次数。对同一次打开的两个采样点，用 idle_published_batches 增量除以 synced_batches 增量可得到区间占比。分母为零时跳过。group_sync_ns 与 group_sync_max_ns 统计成功同步组的累计和最长耗时，仅计 Flusher 执行同步的时间，排除排队、缓冲写出和发布锁等待。checkpoint_build_ns 包含排序和构建，checkpoint_install_ns 统计成功安装清单的累计耗时，不含沿用已有切点的空段回收。recovery_ns 统计本次打开的恢复阶段，replayed_commits 是重放的提交数。另见[回收](gc-policy.md)、[空间](space.md)、[页缓存](backends.md)。
