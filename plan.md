# 计划与想法

> 只登记"当前不做"的方向与灵感；决定启动某项时，先对齐期望再落地设计文档，本条目改为链接引用，不在两处重复展开。

- [ ] V2 演进：投递扇出与 ack 前置 —— **暂缓**，触发条件与方案详见 [docs/分布式消息总线架构演进V2.md](docs/分布式消息总线架构演进V2.md)。
- [ ] 快慢解耦变体：per-subscriber 位点自管（Redis 手动维护 offset，一订阅方一路消费游标）—— **评估后不采纳**：需降级 legacy PullConsumer、提交语义有丢消息窗口、双真源与多实例竞态、N 倍读放大；可靠性弱于 V2 托管位点，解耦目标由 V2 Task-Topic 覆盖（本条为 2026-10 讨论结论，未单独立项）。
- [x] ~~统一脱敏工具函数落地（项目规范第 2 节要求）~~ → 结论：已随 D02 落地于 pkg/mask，覆盖手机/邮箱/密码/token/证件号，后续模块收敛到该实现。
- [ ] 配置中心 gRPC 来源接入：后期配置由配置中心经 gRPC 下发，替换 fileSource 占位（D02 验收时拍板，ConfigSource 抽象已为该替换预留，Load/Watch 接口不变）。启动时另立设计文档，不在 plan 展开细节。
- [x] ~~V1 蓝本分阶段拆分与首个实施模块立项~~ → 结论：拆分顺序与首个启动模块（阶段 0 = internal/config，D02 已完成并归档 docs/history/）已固化为实施基线，正文见 [docs/分布式消息总线架构设计.md](docs/分布式消息总线架构设计.md) 第 13.1 节。
- [x] ~~D01 开发流程规范（用户直接发起，未经常规“先入 plan 再升级”流转）~~ → 结论：验收通过，规则已沉淀至 AGENTS.md「文档与进度管理」与项目规范第 10 节，设计文档归档于 docs/history/开发流程规范-design.md。
- [x] ~~D03 分发与路由（用户直接发起，配置消费侧窄竖切）~~ → 结论：验收通过，dispatcher 路由消费契约（ResolveMQ/ResolveCanal）+ config.RunWatch 热装配落地，归档 docs/history/分发与路由-design.md；熔断/去重/重试/DLQ 等完整分发机制属后续 D0n，启动时另行立项。

### M1 生产链路（D04 窄切分步，按已确认「先 fake 推进」拆解）

- [x] ~~D04 生产链路契约与模型（用户直接发起，M1 窄竖切）~~ → 结论：验收通过，envelope 统一模型（含包内自实现 ULID）+ publish.proto/publishpb 契约生成物入库 + broker Producer 接口/Options/fake 落地，rocketmq.go 因本机依赖阻塞加 `//go:build rocketmq` 隔离待环境启用，归档 docs/history/D04-生产链路契约与模型-design.md。
- [ ] D05 gateway（接入层）：PublishService 实现（校验/组装 Envelope/转投 producer）+ grpc-gateway HTTP/JSON 反代生成（加回 google.api.http 注解、生成 *.pb.gw.go）+ 健康/指标端点。启动时另立设计文档。
- [ ] D06 Go SDK（pkg/sdk）：原生 gRPC 封装 PublishService（超时/重试/连接复用），无 internal 依赖。启动时另立设计文档。
- [ ] D07 PHP SDK（sdk/php）：封装自动生成的 HTTP/JSON（payload base64 自动编解），交付物。启动时另立设计文档。
- [ ] D08 dispatcher 消费侧接真实消息源：broker Consumer/SubscribeRetry 落地，将 D03 路由消费契约接入真实 MQ。启动时另立设计文档（属 M2 边界，与熔断/去重/重试协同）。
- [ ] M1 集成验收：真实 RocketMQ 环境下验证 Go/gRPC 与 PHP/HTTP-JSON 两路发布入 MQ 返回 msg_id；含 `-tags rocketmq` 启用 broker 真实实现与收发验证（依赖可解析环境，见 D04 已知遗留）。
