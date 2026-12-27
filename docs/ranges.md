# v0.4.1 · 批量分配 RID

已知新增数量时，调用 `rs_allocate_range(b, count, &first)`。一次同步请求把连续的 count 个 ID 分给当前 Batch，首个为 first。已有的 `rs_allocate` 等价于申请一个。两者都会等待前面的异步修改并返回此前的执行错误。

下面的函数接管一个已经打开的 Batch，将每条记录的 ID 作为示例载荷。实际应用可以在拿到连续 ID 后先构造对象之间的引用。

```c
rs_result insert_ids(rs_batch *b, uint32_t count) {
    uint64_t first;
    rs_result rc = rs_allocate_range(b, count, &first);
    for (uint32_t i = 0; !rc && i < count; i++) {
        uint64_t id = first + i;
        rc = rs_put(b, id, &id, sizeof id);
    }
    if (rc) {
        rs_result aborted = rs_abort(b);
        return aborted ? aborted : rc;
    }
    return rs_commit(b, NULL);
}
```

- 数量必须大于零。每个 ID 占用一个批次修改名额，超过剩余额度返回 `RS_LIMIT`。失败时输出不变，不会返回部分范围。
- Put 和 Delete 都不能使用超过当前分配游标的 ID，异步执行时返回 `RS_NOT_FOUND`。重开后游标跳过未用的预留号，详见[写入语义](blind-writes.md)。
- 只有显式修改的 ID 进入 Commit。未用的 ID、已中止批次的 ID 都不会重新发放。只有分配、没有修改的空提交仍返回 `RS_INVALID`。
- Writer 串行发号。剩余数量不足时，将缺口按 1024 向上取整，一条 Reserve 记录覆盖所有新增区间，同步成功后才交付。换段仍可能产生额外同步。重开从已持久化的预留上界之后开始，允许跳号。磁盘格式不变。
- 对连续分配的批次，查找修改项先按首个 ID 计算下标并核对 ID，混合修改未命中时，小集合线性查找，大集合按需建立临时哈希表。

## 实测

macOS arm64，单线程，每批至多 512 条，每条 8 字节。相同版本在新库上交替运行两种发号方式各五次。计时从第一批 Begin 开始，到末批 Commit 返回，包含容量触发的检查点，不含建库和末尾显式检查点。对比 `insert_ms` 的中位数。

| 25 万条新增 | 用时 | 吞吐 |
| --- | ---: | ---: |
| 每条 rs_allocate | 1690.864 ms | 14.8 万条/秒 |
| 每批 rs_allocate_range | 299.512 ms | 83.5 万条/秒 |

两组日志大小均为 14,023,584 字节。这个结果适用于已知批量大小的新增场景，逐条调用原接口仍需逐条等待。

```sh
make scale SCALE_RECORDS=250000 SCALE_LOAD=single
make scale SCALE_RECORDS=250000
```

`make check` 覆盖并发范围互斥、部分使用、异步错误、冲突、同步失败和崩溃恢复。跨窗口测试先发出 1023 个 ID 并做检查点，再申请 2050 个后直接退出进程。重开后下一次从 4097 开始。另有 I/O 计数测试确认申请 2049 个 ID 只需一次预留同步，接着申请剩余 1023 个无需同步。

## 提交阶段的新增优化

本批分配的 RID 只可能由本批首次创建。其他批次不能向不存在的 RID 写入非零地址，即使先提交删除，旧地址仍为零。因此 Commit 可以跳过同组和 Mapping 查询。期望不存在的条件通过，携带非零地址的条件仍然冲突。只有条件、没有本批分配标记的 RID 照常查询。

写集合已经有序时跳过 qsort。校验时顺手编码，只有追加成功才推进组内可见边界。冲突留下的编码前缀可由下一批覆盖。运行 `make channel-test` 可检查同组删除、新建、条件失败和后续成功提交，重开后核对可见结果。

在 macOS arm64 上用默认 Snapshot 和 `build/scale` 的 load 模式与 cf54393 交替对照六轮，每轮新库装载 100 万条，每批最多 512 条。旧版 insert_ms 中位数 322.407 ms，新版 321.006 ms。两组耗时范围重叠，无法据此认定端到端吞吐提升。可重复验证的变化是 90 次新增、10 批同组提交时，写集合排序和旧地址查询次数都为零。
