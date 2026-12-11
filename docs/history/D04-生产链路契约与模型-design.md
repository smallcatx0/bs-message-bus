<!-- D04 | 状态：已完成 -->
# 生产链路契约与模型

## 问题

M1 生产链路（蓝本 [分布式消息总线架构设计.md](../分布式消息总线架构设计.md) §13.1-2）尚全部未开工，其中 envelope、proto 契约、broker Producer 是 gateway/SDK/dispatcher 的共同下游依赖：契约不定，后续每个模块各自臆造；且无真实 RocketMQ 环境，集成验收被阻塞。按已确认的「窄切分步 + fake 推进」策略，D04 先落这条最底层的窄竖切，使生产链路的核心契约可单测、可 mock、可被 D05+ 直接消费。

范围（D04-0 拍板）：
- `internal/envelope`：统一消息模型与编解码（蓝本 §5）；
- `proto/publish/v1/publish.proto` + 生成物 `pkg/publishpb`：生产端跨边界契约（蓝本 §6.2/§6.3）；
- `internal/broker` Producer 侧：接口 + 内存 fake + RocketMQ 5.x 真实实现（蓝本 §6.4）。

范围外（→ plan.md 候选，后续 D0n）：gateway 服务端、`pkg/sdk`（Go）、`sdk/php`、dispatcher 消费侧接真实消息源、M1 真实 MQ 集成验收、grpc-gateway HTTP/JSON 反代生成物。

## 规则与约束

- 工程规则一律链接引用，不复述：[项目规范.md](../../项目规范.md)（日志 §1、错误脱敏 §2、中文 GoDoc §3、显式超时 §5、覆盖率 §7）、[AGENTS.md](../../AGENTS.md)（精简与抽象、变更影响验证）。
- 依赖方向（蓝本 §6.10）：envelope 无依赖；broker → envelope；publishpb 为生成物、零 internal 依赖。
- 蓝本为选型基线（§2.3），本设计不偏离；偏差须记录在下方决策。

## 方案与决策记录

### D04-1 ID 生成锁定 ULID

`msg_id`/`trace_id` 用 ULID（蓝本 TODO 7 建议）：时钟可排序、多实例天然不冲突，避免雪花算法的 worker-id 注册中心依赖。

**实施修订（2026-11）**：原计划取 `oklog/ulid/v2`，实测其唯一 v2 tag（v2.0.0）的 go.mod 路径仍为 `github.com/oklog/ulid`（不带 /v2），在 Go modules 下不可用（上游发布缺陷，v2.1.0 标签不存在）。改为 envelope 包内自包含最小实现（约 90 行，含标准 48bit 时间戳 + 80bit 熵布局与 Crockford Base32 编解码，与其他语言 ULID 库互操作）；同毫秒熵自增保序、时钟回拨沿用上次时间戳。不提取到 `pkg/`：当前唯一使用方是本包（AGENTS.md 精简与抽象），第二处真实需求出现时再下沉。binlog 确定性位点派生键（蓝本 §5.2 P0-1）属 M3 canal 解析职责，本切片只保留 `BinlogEvent` 结构定义，不实现派生。

### D04-2 Envelope 对外面收敛为三函数

`New(topic, tag, payload)` 自动填充 msg_id/trace_id/timestamp；`Encode/Decode` 整体 JSON（蓝本 §5.3）。trace_id 透传场景（上游网关带入）不在 New 参数中预设——调用方构造后直接覆写字段即可，不提前为单次使用提取 WithXxx 变体（AGENTS.md「精简与抽象」）。`Source`/`Kind`/`BizKey`/`Headers` 同理由调用方赋值，保持「纯模型 + 最小构造」定位。

### D04-3 proto 工具链与生成范围

- 本机无 protoc 且不允许手工下载安装二进制，工具链统一走 Go 生态可复现安装（纯 Go 方案，版本锁定见下）：
  - `buf`（`github.com/bufbuild/buf/cmd/buf`）作为 proto 编译器（含 protobuf 标准 WKT，本契约无 googleapis 依赖时可直接编译）；
  - `protoc-gen-go`（`google.golang.org/protobuf/cmd/protoc-gen-go`）生成消息；
  - `protoc-gen-go-grpc`（`google.golang.org/grpc/cmd/protoc-gen-go-grpc`）生成 gRPC stub。
- 本期仅生成 `*.pb.go` + `*_grpc.pb.go`；grpc-gateway 反代（`*.pb.gw.go`）推迟到 gateway 立项（D05+）。**实施修订**：`google.api.http` 注解仅被 grpc-gateway 插件消费，却会使 proto 编译依赖 googleapis 的 `annotations.proto`（本机无该 WKT）；为不在 D04 引入未使用依赖（AGENTS.md 精简与抽象），注解**推迟到 D05** 随 `*.pb.gw.go` 一并加回（HTTP 路由约定已写入 proto 头注释，字段不受影响）。
- 工具链（本机无 protoc/docker）：纯 Go 方案 `buf` v1.47.2（编译器）+ `protoc-gen-go` v1.34.2 + `protoc-gen-go-grpc` v1.4.0，由 `scripts/gen-proto.sh` 统一安装与调用；`buf.gen.yaml` 的 `opt.module` 使产物平铺到 `pkg/publishpb/`。
- **生成物入库**（蓝本 TODO 12 倾向项，此处拍板）：PHP SDK 消费方与 CI 不依赖 protoc 工具链；脚本与版本锁定保证可重现再生成。

### D04-4 批量与体积上限默认值（蓝本 TODO 8 拍板）

仅写入本设计（契约语义约定），proto 与代码不做校验（校验属 gateway 职责，D05+ 接线）：
- `PublishBatch` 单次上限 **100 条**；
- 单消息 payload 上限 **4MB**（对齐 RocketMQ 5.x 默认消息体上限）。

### D04-5 broker Producer 边界

- 接口 `Producer{Send/SendDelayed/Close}`（蓝本 §6.4），`Options` 显式配置 endpoints/超时/重试（规范 §5/§6，不依赖库默认值）。
- `fake.go`：内存实现，记录已发消息、可编程错误注入、可模拟延迟消息到期取出——供本包单测与后续 D0n（dispatcher 接真实消息源、gateway 集成单测）复用，此为提取独立文件的理由（第二处真实调用方预期确定）。
- `rocketmq.go`：封装 `apache/rocketmq-clients/golang/v5`。**实施修订（环境阻塞）**：目标依赖需 go>=1.24（v5.1.3/1.4），本地 go 1.23.1 不兼容，改用 v5.1.2（go 1.17）；但其传递依赖 `google.golang.org/api/support/bundler`、`github.com/go-playground/locales` 在本机 GOPROXY 持续返回损坏 zip（重试无效），无法拉取。为不阻塞 D04 其余交付，`rocketmq.go` 加 `//go:build rocketmq` 构建标签隔离，默认不参与编译/测试；代码已按 v5.1.2 真实 API 写好，待目标环境依赖可解析后以 `-tags rocketmq` 启用并补编译/集成验证（见「已知遗留」）。

### D04-6 依赖引入

`go.mod` 新增：`google.golang.org/protobuf` v1.34.2、`google.golang.org/grpc` v1.67.0（publishpb 需要），及配套的 `google.golang.org/genproto`（拆分后的 base + googleapis/api + googleapis/rpc，均 pin 到 2024-08-14 版以避开需 go>=1.26 的新版）。ULID 改为包内自实现，不新增依赖（见 D04-1 修订）。`apache/rocketmq-clients/golang/v5` v5.1.2 因环境下载阻塞，尚未正式入 `go.mod`（代码仅 `-tags rocketmq` 引用）。工具（buf/插件）经 `go install` 即取即用，不进模块依赖。

## 状态勾点（关键里程碑）

- [x] internal/envelope：模型 + New/Encode/Decode + 单测（往返/边界/并发/回拨，覆盖率 97.5%）
- [x] proto/publish/v1/publish.proto + buf.gen.yaml + scripts/gen-proto.sh（工具链版本锁定）
- [x] pkg/publishpb 生成物入库、编译通过 + 契约冒烟测试
- [x] internal/broker：Producer 接口 + Options 校验 + fake（含错误注入/延迟到期）；rocketmq 实现（加 `//go:build rocketmq` 隔离，环境阻塞待启用）
- [x] 单测覆盖率 >= 85%（envelope 97.5% / broker 100%，生成物豁免，规范 §7）
- [x] go build / go test -race / go vet / staticcheck 全绿（默认标签）
- [x] curr.md / plan.md 按 AGENTS.md 约定同步（已随归档完成）

## 验收结论

验收通过（2026-12，用户确认）。默认标签下 `go build ./cmd/...`、`go vet`、staticcheck 零告警、`go test -race` 全绿（envelope/broker/publishpb），新代码覆盖率 envelope 97.5%/broker 100%（publishpb 为生成物豁免）。交付 `internal/envelope`（统一模型 + New/Encode/Decode + 包内自实现 ULID）、`proto/publish/v1` + `pkg/publishpb`（生成物入库 + 契约冒烟测试）、`internal/broker`（Producer 接口 + Options 校验 + 内存 fake）。生产链路核心契约已就绪，可被 D05+ 直接消费；下列遗留归后续 D0n。

### 已知遗留（验收时须转录）

- **rocketmq.go 未编译验证**：依赖在本机 GOPROXY 下载遇损坏 zip（`google.golang.org/api/support/bundler`、`github.com/go-playground/locales`），已加 `//go:build rocketmq` 隔离；需在依赖可解析的环境（建议 GOPROXY=direct 或可用代理）以 `-tags rocketmq` 编译并补集成验证。
- **`go mod tidy` 陷阱**：`go mod tidy` 会扫描含 `//go:build rocketmq` 文件的 import 并尝试解析 rocketmq 依赖，在本机环境会报错；且 publishpb 直接依赖的 `grpc`/`protobuf` 因此仍标 `// indirect`。待 rocketmq 依赖可解析后统一跑 `go mod tidy` 修正。
- RocketMQ 真实收发未验证（无环境），待 M1 集成验收补跑（plan.md 条目）。
- grpc-gateway HTTP/JSON 反代生成物未生成、`google.api.http` 注解未加回（D05+）。
- 批量/体积上限校验未在 gateway 实现（契约值已定，D05+ 接线）。
