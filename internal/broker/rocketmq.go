//go:build rocketmq

// 构建隔离说明（D04-5，环境阻塞遗留）：
// 本机 GOPROXY 对 rocketmq v5 的传递依赖（google.golang.org/api/support/bundler、
// github.com/go-playground/locales）持续返回损坏 zip，无法拉取，故默认不编译本文件。
// 代码已按 apache/rocketmq-clients/golang/v5@v5.1.2 真实 API 编写（NewProducer/
// Config/Message.SetTag/SetKeys/SetDelayTimestamp/Producer.Send/GracefulStop）。
// 依赖可解析后启用方式：
//
//	go get github.com/apache/rocketmq-clients/golang/v5@v5.1.2
//	go build -tags rocketmq ./...
//	go test  -tags rocketmq ./internal/broker/
package broker

import (
	"context"
	"fmt"
	"sync"
	"time"

	rmq "github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"

	"message-bus/internal/envelope"
)

// rocketProducer 基于 apache/rocketmq-clients v5（gRPC）的 Producer 实现（蓝本 §2.3/§6.4）。
//
// 关键决策：构造期仅校验参数、不建立连接（D04-5），底层 producer 在首次发送时
// 懒初始化，Close 幂等——使本切片可在无 MQ 环境下单测构造校验路径，且契合优雅关闭。
type rocketProducer struct {
	opts Options

	mu      sync.Mutex
	started bool
	inner   rmq.Producer
	closeOK bool
}

// NewRocketProducer 按显式配置创建 RocketMQ producer（不建连接，见类型注释）。
func NewRocketProducer(opts Options) (Producer, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	return &rocketProducer{opts: opts}, nil
}

// ensure 首次发送时惰性创建并启动底层 producer（双检锁，并发安全）。
func (p *rocketProducer) ensure() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return p.errStarted()
	}

	cfg := &rmq.Config{
		Endpoint:  p.opts.Endpoint,
		NameSpace: p.opts.NameSpace,
		Credentials: &credentials.SessionCredentials{
			AccessKey:    p.opts.AccessKey,
			AccessSecret: p.opts.AccessSecret,
		},
	}
	opts := []rmq.ProducerOption{rmq.WithMaxAttempts(p.opts.MaxAttempts)}
	if len(p.opts.Topics) > 0 {
		opts = append(opts, rmq.WithTopics(p.opts.Topics...))
	}

	inner, err := rmq.NewProducer(cfg, opts...)
	if err != nil {
		// 不外泄 Endpoint/凭据（规范 §2），仅回显失败动作
		return fmt.Errorf("broker: 创建 producer 失败: %w", err)
	}
	if err := inner.Start(); err != nil {
		return fmt.Errorf("broker: 启动 producer 失败: %w", err)
	}
	p.inner = inner
	p.started = true
	return nil
}

// errStarted 已启动时返回关闭态检查（Close 后禁止再发送，避免用已释放连接）。
func (p *rocketProducer) errStarted() error {
	if p.closeOK {
		return fmt.Errorf("broker: producer 已关闭")
	}
	return nil
}

// Send 编码信封为 body（整体 JSON，蓝本 §5.3），以 msg_id/biz_key 作 keys 便于查询、
// tag 作过滤，同步发送到 e.Topic，受 SendTimeout 约束。
func (p *rocketProducer) Send(ctx context.Context, e *envelope.Envelope) error {
	if err := p.ensure(); err != nil {
		return err
	}
	body, err := envelope.Encode(e)
	if err != nil {
		return err // 编码错误已含 msg_id、无敏感字段
	}
	msg := &rmq.Message{Topic: e.Topic, Body: body}
	if e.Tag != "" {
		msg.SetTag(e.Tag)
	}
	// keys 承载幂等/查询锚点（msg_id 必带，biz_key 可选），供控制台按 key 定位
	if e.BizKey != "" {
		msg.SetKeys(e.MsgID, e.BizKey)
	} else {
		msg.SetKeys(e.MsgID)
	}
	return p.send(ctx, msg, e.Topic, e.MsgID)
}

// SendDelayed 发送延后可见消息（重试/park，蓝本 §6.4/§8）：RocketMQ 5.x 以
// SetDelayTimestamp 投递定时消息，接口化以便换 Kafka 时降级为多级 retry topic。
func (p *rocketProducer) SendDelayed(ctx context.Context, topic string, body []byte, delay time.Duration) error {
	if err := p.ensure(); err != nil {
		return err
	}
	if delay <= 0 {
		return errInvalidDelay
	}
	msg := &rmq.Message{Topic: topic, Body: body}
	msg.SetDelayTimestamp(time.Now().Add(delay))
	return p.send(ctx, msg, topic, "")
}

// send 统一发送入口：施加 SendTimeout（规范 §5 外部调用显式超时）并校验回执。
func (p *rocketProducer) send(ctx context.Context, msg *rmq.Message, topic, msgID string) error {
	tctx, cancel := context.WithTimeout(ctx, p.opts.SendTimeout)
	defer cancel()

	receipts, err := p.inner.Send(tctx, msg)
	if err != nil {
		return fmt.Errorf("broker: 发送失败 topic=%q msg_id=%q: %w", topic, msgID, err)
	}
	// 空回执视为未投递（异常边界，如实报错触发上层重试，不静默 ack）
	if len(receipts) == 0 {
		return fmt.Errorf("broker: 发送无回执 topic=%q msg_id=%q", topic, msgID)
	}
	return nil
}

// Close 幂等释放底层 producer（配合 bootstrap 清理链，蓝本 §11.2）。
func (p *rocketProducer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || p.closeOK {
		p.closeOK = true
		return nil
	}
	p.closeOK = true
	if err := p.inner.GracefulStop(); err != nil {
		return fmt.Errorf("broker: 关闭 producer 失败: %w", err)
	}
	return nil
}
