# snowflake

64 位雪花 ID 生成器（`github.com/pmbdlw/snowflake`），只用 Go 标准库，与具体项目无关：纪元、位分配、节点号都由调用方配置。

## 位布局

```
| 0 | 时间戳（默认 41 位，毫秒） | 节点号（默认 10 位） | 序列号（默认 12 位） |
```

- 默认：节点号 0–1023，每节点每毫秒 4096 个，时间戳约可用 69 年（从纪元算起）。
- `NodeBits`、`SeqBits` 可调，两者之和不超过 31；时间戳占剩下的位数。
- 同一个生成器的 ID 严格递增；不同节点之间大致按时间递增，适合作 B-tree 主键。

## 用法

```go
node, err := snowflake.NodeFromEnv("MYAPP_SNOWFLAKE_NODE") // 未设置时报错，不会默认成 0
if err != nil {
	log.Fatal(err)
}
gen, err := snowflake.New(snowflake.Config{
	Epoch: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), // 项目上线前确定，之后不能改
	Node:  node,
})
if err != nil {
	log.Fatal(err)
}
id, err := gen.Next()          // 并发安全，进程内共用一个 gen
fmt.Println(gen.Decompose(id)) // {Time Node Seq}，排查问题用
```

## 注意事项

- **节点号必须唯一**：同一时刻每个运行中的进程用不同的节点号，否则会生成重复 ID。Kubernetes 可用 StatefulSet 序号，或启动时从 Redis / 数据库租用。
- **纪元和位分配上线后不能改**：改了会与已生成的 ID 冲突。
- **时钟**：运行期间按单调时钟计时，NTP 回拨不影响；进程重启时若系统时间比上次运行还早（大幅回拨），可能与旧 ID 重复，部署时先同步时钟再启动。时钟早于纪元时 `New` / `Next` 返回 `ErrClockBeforeEpoch`。
- **传给前端用字符串**：JavaScript 只能精确表示 2^53 以内的整数，Go 结构体字段加 `json:",string"`。
- **性能**：每个生成器每毫秒最多 2^SeqBits 个（默认 4096，即约 400 万/秒），用完后等到下一毫秒。

## 开发

测试放在 `test/`（外部测试包，只测导出接口），不和源码混在一起：

```bash
gofmt -l . && go vet ./... && golangci-lint run
go test -race -count=1 -coverpkg=./... ./...
go test -run x -bench . ./test
```

## 许可

MIT，见 [LICENSE](LICENSE)。
