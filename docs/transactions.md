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
