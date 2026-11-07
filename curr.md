# 当前状态

- 项目：分布式消息总线（Go 中台，收口 RocketMQ），蓝本见 [docs/分布式消息总线架构设计.md](docs/分布式消息总线架构设计.md)。
- 进行中：（无）。D03 分发与路由（配置消费侧窄竖切：dispatcher 路由消费契约 + config 热装配函数 RunWatch）已验收通过并归档，设计文档见 [docs/history/分发与路由-design.md](history/分发与路由-design.md)。
- 骨架已就绪：配置加载、zap 日志（pkg/logger）、心跳指标、优雅关闭；config 测试 flaky 问题已修复（见已知问题）。
- 已完成（未立项轻量迭代，2026-11）：参照 tank 脚手架改造 internal/bootstrap——清理函数升级为具名 Cleanup 步骤（签名 func(ctx) error、sync.Once 幂等）；WaitingExit 支持服务 Done() 故障通道（为 M1 接入预留）；看门狗增加超时强退与 goroutine 收敛保障；Heartbeat 改显式参数由 cmd 层读配置；日志改 zap 结构化字段。旧 waitForSignal/cleanupWithTimeout/runCleanup 被 waitForExit/closeResource 取代；与 tank 的差异：保留 forceExit 注入点与启动时 signal.Notify，以适配 Windows 无法模拟真实信号的既有约束，信号链路走注入通道单测。
- 已完成：D01 开发流程规范、D02 配置抽象与热更新（pkg/mask 脱敏随之落地）、D03 分发与路由窄竖切，均已归档 docs/history/（D02 见 [docs/history/配置抽象与热更新-design.md](history/配置抽象与热更新-design.md)）。
- 剩余业务模块（生产 SDK、消费分发全量、BinLog 订阅）未开工；fileSource 仅为占位，配置终态经配置中心 gRPC 下发（已录入 [plan.md](plan.md)）；dispatcher 已落路由消费一角（D03），熔断/去重/重试/DLQ 属后续 D0n。

# 已知问题

- （已修复 2026-11）internal/config 两个 Windows 存量 flaky 用例：`TestFileSource_Watch_RenameSave` 因目标文件被短暂持句柄致 `os.Rename` 报 Access is denied，测试层新增 `atomicReplace`（rename 重试 + copy+remove 降级兜底）；`TestFileSource_Watch_ReloadOnChange` 因写入早于 watcher 注册完成致 2s 超时，改为 Watch 后沉降 100ms 并将事件等待放宽至 5s。仅改 `file_test.go` 不动生产代码，`go test -race ./internal/config/ -count=3` 与不带 -race 复跑均稳定通过。
- （无）统一脱敏工具函数已随 D02 落地于 pkg/mask，config 为首个使用方。

# 下一步

- 蓝本 M1 生产链路（envelope→publishpb→broker Producer→gateway→sdk）启动时另立 D04 设计文档（先对齐期望），届时 dispatcher 消费侧接真实消息源。
