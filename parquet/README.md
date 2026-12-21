# 异步 Parquet Writer

```go
import "github.com/yesgs/qlog/parquet"

type Row struct {
    ID int64 `parquet:"request_id,delta"`
    Host string `parquet:"host,dict"`
    Price *int64 `parquet:"price,optional"`
}

w, err := parquet.New(parquet.Config[Row, Row]{
    BaseDir: "/data", Name: "request",
    Location: time.FixedZone("UTC+8", 8*3600),
    Snapshot: func(r Row) (Row, error) {
        r.Host = strings.Clone(r.Host)
        if r.Price != nil { r.Price = new(*r.Price) }
        return r, nil
    },
})
if err != nil { return err }
registry.MustRegister(parquet.NewCollector(w))
if err := w.Write(Row{ID: 1, Price: new(int64(0))}); err != nil { log.Print(err) }
return w.Shutdown(ctx)
```

每个流使用独立的目录、队列和后台写协程。Snapshot 在调用方协程内并发执行，须在返回前复制所有借用或可变的数据。它可以把业务类型 T 转换为存储结构体 R。无效配置、重复列、与流压缩算法冲突的列标签在 New 时返回错误。支持 Snappy（默认）、Zstd 和 Uncompressed，扩展名依次为 `.snappy.parquet`、`.zstd.parquet`、`.parquet`。

- QueueRecords 默认 16384，包含正在快照的预占。按条数限流，引用的字节没有硬上限。BatchRecords 默认 1024，FlushInterval 默认 100ms。跨分钟和停机也会提交剩余批次。
- RowGroupRecords 默认 8192，RowGroupBytes 默认 16 MiB。每次最多写 64 行后估算本组体积，任一阈值达到即写出行组。大记录可能超出软阈值。内存预算还需考虑队列、字典和编码缓冲。
- TryWrite 区分 AdmissionQueued、AdmissionDropped（满队列或降级）和 AdmissionRejected（已关闭或快照异常）。Write 仅在拒绝时返回错误。成功提交快照时确定入队分钟和顺序。
- 写入、同步、发布失败或后台 panic 时，清空积压、丢弃未封存记录并使旧预占失效。默认从 100ms 开始指数退避至 1s。退避后第一条有效记录会单独成文件，只有成功发布才恢复普通准入。失败数据无 WAL、无重放。
- 每分钟在 Footer、Sync 和文件关闭成功后，通过同目录硬链接发布文件。目录需支持硬链接。上传端只读已发布文件，忽略 `.active`。进程崩溃可能损失整段和积压。文件保留与清理由外部程序负责。
- Shutdown 停止新准入，等待快照、排空与封存。超时只结束当前等待。重复调用返回最终结果，包括尚未恢复的故障。成功发布后清理活动文件名失败只告警。退出前检查返回值。
- [Grafana 面板](../monitoring/grafana-parquet.json) 使用 `qlog_parquet_` 指标。QueuedRecords = SealedRecords + PendingRecords + AbandonedRecords。FailedRecords = DroppedRecords + AbandonedRecords。收到后被拒绝的调用单独统计。WrittenRecords 仅表示行组写出，成功量以 SealedRecords 为准。
