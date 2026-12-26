# 独立验证 Mapping

[测试程序](../tests/mapping_only.c)只链接 base、Mapping 公共代码和选定后端。它用整数模拟地址，不创建 Segment，不启动 Writer，也不读写 CURRENT。切换后端时分别编译，每次运行使用独立临时目录。

```sh
make mapping-test
make MAPPING=radix mapping-only MAP_RECORDS=1000000
make MAPPING=lsm mapping-only MAP_RECORDS=1000000
```

默认后端为 Snapshot。mapping-test 固定装载 8,192 条，已纳入 make check。mapping-only 默认装载 100 万条，可指定 4,096 至 1 亿条。测试把引擎分配预算固定为 64 MiB，文件系统页缓存另计。

测试先验证内存不足与预留上限，再装载连续 RID。冻结后对同一 RID 删除，并更新另一个 RID，检查新表能遮蔽冻结表和旧根。继续发布十代，覆盖多文件后端的归并。最后写出一个新候选，放弃发布并销毁实例，按原元数据重开，逐条验证可见项并清理孤立文件。这一步模拟未发布的候选，进程崩溃与持久化顺序由引擎测试覆盖。

输出中的 ns/query 包含生成随机 RID、查询和核对结果，共十万次。heap 表示重开后当时记账的堆字节数。它们不能代表完整 Get 的延迟或构建时的峰值。需要评估数据段读取、组提交和检查点的整体代价时，使用[引擎基准](backends.md)。

## 宿主约定

[内部接口](../src/mapping/mapping.h)由引擎或独立测试调用。宿主负责互斥、日志和持久根的选择。

1. 初始化时借入目录 FD、UUID 和内存预算。实例地址和借入资源必须稳定到 destroy 返回。重开时从已安装的元数据恢复 generation、covered、cut 和两种 ID 预留上界，让 seq 从 covered 开始，再打开后端。不能按最大文件名选根。
2. 宿主验证每批小端 RID、地址对并提前预留空间。RID 非零，地址零表示删除。apply 的长度单位是字节，每对占 16 字节，每次调用推进一次序号。宿主决定何时冻结，reserve 只限制本次请求并保证容量。
3. 将候选清零，填入切点和两种 ID 上界。独占访问下 prepare，确保日志持久后 freeze。prepare 失败自行清理，成功后必须发布或丢弃一次。构建期间固定旧根和冻结表，新提交进入活动表。
4. build 成功后由宿主持久安装根，再独占调用 publish。冻结后若构建或安装失败，discard 释放候选资源，停止写入并按有效根重开。仅在确认有效根和依赖链后清理孤立文件。独立测试只在内存中保存根信息，不能单独提供跨进程恢复。
