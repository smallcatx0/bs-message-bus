# 当前状态

- 项目：分布式消息总线（Go 中台，收口 RocketMQ），蓝本见 [docs/分布式消息总线架构设计.md](docs/分布式消息总线架构设计.md)。
- 骨架已就绪：配置加载、zap 日志（pkg/logger）、心跳指标、优雅关闭；bootstrap 生命周期编排为具名 Cleanup 步骤（sync.Once 幂等）+ WaitingExit 服务故障通道，信号链路走注入通道单测以适配 Windows 无法模拟真实信号的约束。
- 已落地的核心契约与模块：internal/config（含 pkg/mask 脱敏、RunWatch 热装配）、internal/dispatcher（路由消费契约 ResolveMQ/ResolveCanal）、internal/envelope（统一消息模型 + New/Encode/Decode + 包内自实现 ULID）、pkg/publishpb（生产链路 gRPC 契约生成物）、internal/broker（Producer 接口 + Options 校验 + 内存 fake）。
- 剩余业务模块（gateway 接入层、Go/PHP SDK、dispatcher 消费侧全量含熔断/去重/重试/DLQ、BinLog 订阅）未开工；fileSource 仅为占位，配置终态经配置中心 gRPC 下发（已录入 [plan.md](plan.md)）。

# 已知问题

- （已修复）internal/config 两个 Windows 存量 flaky 用例（`TestFileSource_Watch_RenameSave`、`TestFileSource_Watch_ReloadOnChange`）：仅改 `file_test.go` 不动生产代码，`go test -race ./internal/config/ -count=3` 与不带 -race 复跑均稳定通过。
- （阻塞待环境）internal/broker/rocketmq.go 加 `//go:build rocketmq` 构建标签隔离：本机 GOPROXY 对 apache/rocketmq-clients v5.1.2 的传递依赖（`google.golang.org/api/support/bundler`、`github.com/go-playground/locales`）持续返回损坏 zip，无法拉取。代码已按 v5.1.2 真实 API 写好，默认不参与编译，默认 build/test/vet/staticcheck 全绿；待依赖可解析环境以 `-tags rocketmq` 启用并补编译/集成验证（注：rocketmq 依赖未就绪前勿跑 `go mod tidy`，会因扫描 tagged 文件报错，且 grpc/protobuf 仍标 `// indirect`）。
- 统一脱敏工具函数已落地于 pkg/mask，config 为首个使用方。

# 下一步

- 推进 M1 后续：D05 gateway（PublishService 接 producer）→ D06 Go SDK → D07 PHP SDK → D08 dispatcher 消费侧接真实消息源；M1 真实 RocketMQ 集成验收待环境就绪后补跑（条目见 [plan.md](plan.md)）。
