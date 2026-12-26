# 条件提交与恢复

从 v0.9.1 开始，`rs_expect` 可以放在写入之前或之后，也可以只校验一个从未写入的 RID。例如更新叶页时，可以要求父页仍然指向读到的物理版本。

```c
rs_result update_leaf(rs_store *s, uint64_t parent, const rs_token *pt,
                      uint64_t leaf, const rs_token *lt, const void *data, size_t n) {
    rs_batch *b;
    rs_result e = rs_begin(s, &b);
    if (e) return e;
    if ((e = rs_expect(b, parent, pt)) || (e = rs_expect(b, leaf, lt)) ||
        (e = rs_put(b, leaf, data, n))) {
        rs_abort(b);
        return e;
    }
    return rs_commit(b, NULL);
}
```

传 NULL 要求不存在。同一 RID 重复相同条件只占一个名额，矛盾条件使该批次失败。默认最多 4096 个不同条件，可通过 RIDSTORE_MAX_BATCH_CONDITIONS 修改。条件和写入分别计数，Commit 至少包含一条实际变更。

入队成功后，Wait 可以检查参数和容量错误。只有 Commit 才检查条件是否满足。Writer 合并两个有序集合，按组内提交顺序读取当前地址，条件不匹配则整批返回 RS_CONFLICT。条件不写日志，重放只应用已经通过检查的写入。GC 搬迁也会使令牌失效，冲突后应重新读取受影响的路径。多个 Get 不共享快照。

## v0.9.2 提交结果查询

在提交前保存 `uint64_t bid = rs_batch_id(b)`。Commit 和 Abort 会消耗句柄。遇到 RS_UNKNOWN 时，先关闭并重新打开同一个库，再调用 `rs_batch_status(s, bid, &info)`。批次号只在本库内有意义。

| 结果 | 含义 |
| --- | --- |
| RS_BATCH_OPEN | 仍开放或正在等待组提交发布 |
| RS_BATCH_COMMITTED | 已发布或恢复时已重放，commit_seq 有效 |
| RS_BATCH_ABORTED | 已明确取消或在提交前失败 |
| RS_BATCH_EXPIRED | 缺乏证据，不能据此重试非幂等操作 |
| RS_NOT_FOUND | 超出当前发号范围 |

当前进程按完成顺序保留最近 RIDSTORE_STATUS_RETENTION 条终态，默认 1024 条，包含内部搬迁。重开仅从检查点之后的 Commit 和 Abort 重建，未写日志的失败、未用的预留号以及已被检查点覆盖的终态都可能返回 EXPIRED。没有增加同步写入。需要长期去重的业务应在同一批次内写入业务请求标识。

## v0.9.3 批次索引和未提交引用

连续 RID 在数组中直接定位。离散查找从 64 项开始按需建立开放寻址索引，条件和写集合分别管理。索引保存一基数组下标，扩容后仍有效，内存不足时回退到线性扫描。排序只发生在提交阶段，此后不再使用索引。

每个段在内存中维护 pending，统计仍有机会提交的 Put 地址。批次内覆盖或删除会释放前一个地址。Commit 追加成功后，未提交引用转给组提交缓冲区，直到发布完成或同步失败才释放。取消和条件失败直接释放。段目录扩容和删除时保留计数，重开从零开始。GC 和状态查询读取段内计数，无需遍历所有开放批次。
