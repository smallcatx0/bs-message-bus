// Package broker RocketMQ 适配层（蓝本 §3.2/§6.4）：对上暴露与具体客户端解耦的
// Producer 抽象，屏蔽连接、编码、超时细节；实现可替换、可 mock、可单测（蓝本 §2.2）。
//
// 依赖方向（蓝本 §6.10）：broker → envelope，不反向依赖 config/dispatcher。
// D04 只落地 Producer 侧；Consumer/SubscribeRetry 随 M2 dispatcher 立项落地。
package broker

import (
	"context"
	"errors"
	"time"

	"message-bus/internal/envelope"
)

// Producer 消息发送抽象（蓝本 §6.4）。
type Producer interface {
	// Send 发送一条信封到其 Topic（同步，受 Options.SendTimeout 约束）。
	Send(ctx context.Context, e *envelope.Envelope) error
	// SendDelayed 投递到指定 topic 并延后可见：承载 per-sub RetryTask 的指数退避与
	// park（蓝本 §5.4/§6.4）。body 为已编码负载（Envelope 或 RetryTask JSON）。
	SendDelayed(ctx context.Context, topic string, body []byte, delay time.Duration) error
	// Close 释放底层连接（配合优雅关闭，蓝本 §11.2）。
	Close() error
}

// Options Producer 构造参数，全部显式配置、不依赖库默认值（规范 §5/§6）。
// 敏感字段（AccessSecret）不进日志与错误信息（规范 §2）。
type Options struct {
	Endpoint     string        // RocketMQ 接入点（host:port），必填
	AccessKey    string        // 鉴权 AK（内网免鉴权场景可空）
	AccessSecret string        // 鉴权 SK（敏感，日志/错误须脱敏）
	NameSpace    string        // 命名空间（可空）
	SendTimeout  time.Duration // 单次 Send 显式超时，必须 > 0
	MaxAttempts  int32         // 客户端侧发送重试次数，>= 1
	Topics       []string      // 预绑定 topic 列表（可空，减少首发送路由发现延迟）
}

// validate 构造期入参校验（边界层一次，规范 §2）。错误信息不含 AccessSecret/Endpoint
// 明文（脱敏，规范 §2）：仅回显字段名与非法原因。
func (o Options) validate() error {
	if o.Endpoint == "" {
		return errors.New("broker: Endpoint 不可为空")
	}
	if o.SendTimeout <= 0 {
		return errors.New("broker: SendTimeout 必须大于 0")
	}
	if o.MaxAttempts < 1 {
		return errors.New("broker: MaxAttempts 至少为 1")
	}
	return nil
}
