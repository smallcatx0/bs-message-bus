package broker

import (
	"context"
	"errors"
	"sync"
	"time"

	"message-bus/internal/envelope"
)

// FakeProducer 内存态 Producer（D04-5）：记录已发消息、可编程错误注入、可模拟延迟
// 消息到期取出。供本包单测与后续 D0n（dispatcher 接真实消息源、gateway 集成单测）
// 复用——这是它独立成文件而非内联进测试的理由（预期第二处真实调用方确定）。
//
// 无外部依赖、无真实网络，实现与 rocketProducer 满足同一 Producer 契约。
type FakeProducer struct {
	mu       sync.Mutex
	sent     []*envelope.Envelope
	delayed  []delayedRecord
	sendErr  error // 非空则 Send/SendDelayed 直接返回该错误
	closeErr error
	closed   bool
	now      func() time.Time // 可注入时钟，便于延迟到期确定性测试
}

type delayedRecord struct {
	topic       string
	body        []byte
	availableAt time.Time
}

// NewFakeProducer 创建内存 producer，默认无错误、时钟为 time.Now。
func NewFakeProducer() *FakeProducer {
	return &FakeProducer{now: time.Now}
}

// SetSendErr 编程化注入发送错误（nil 清除）；仅影响后续 Send/SendDelayed。
func (f *FakeProducer) SetSendErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendErr = err
}

// SetCloseErr 编程化注入关闭错误，覆盖 Close 异常清理路径测试。
func (f *FakeProducer) SetCloseErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeErr = err
}

// Send 记录信封副本（隔离调用方后续修改），命中注入错误则返回。
func (f *FakeProducer) Send(_ context.Context, e *envelope.Envelope) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return f.sendErr
	}
	cp := *e
	f.sent = append(f.sent, &cp)
	return nil
}

// SendDelayed 记录延迟消息（availableAt = now+delay），delay<=0 视为非法。
func (f *FakeProducer) SendDelayed(_ context.Context, topic string, body []byte, delay time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return f.sendErr
	}
	if delay <= 0 {
		return errInvalidDelay
	}
	cp := make([]byte, len(body))
	copy(cp, body)
	f.delayed = append(f.delayed, delayedRecord{topic: topic, body: cp, availableAt: f.now().Add(delay)})
	return nil
}

// DrainDelayed 取出并移除 availableAt<=截止时刻 的延迟消息，模拟 MQ 到期投递，
// 供重试链路测试确定性驱动（不依赖真实等待）。
func (f *FakeProducer) DrainDelayed(until time.Time) []Delayed {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Delayed
	kept := f.delayed[:0]
	for _, d := range f.delayed {
		if !d.availableAt.After(until) {
			out = append(out, Delayed{Topic: d.topic, Body: d.body, AvailableAt: d.availableAt})
		} else {
			kept = append(kept, d)
		}
	}
	f.delayed = kept
	return out
}

// Sent 返回已同步发送的信封快照（只读拷贝切片，元素为内部记录指针副本）。
func (f *FakeProducer) Sent() []*envelope.Envelope {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*envelope.Envelope, len(f.sent))
	copy(out, f.sent)
	return out
}

// DelayedCount 当前未取出的延迟消息条数。
func (f *FakeProducer) DelayedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.delayed)
}

// Closed 是否已关闭。
func (f *FakeProducer) Closed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// Close 标记关闭并返回注入的关闭错误（若有）。
func (f *FakeProducer) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return f.closeErr
}

// Delayed 一条到期的延迟消息读出视图。
type Delayed struct {
	Topic       string
	Body        []byte
	AvailableAt time.Time
}

// errInvalidDelay 延迟非法（fake 与真实实现同口径，包内共享一个 sentinel）。
var errInvalidDelay = errors.New("broker: SendDelayed delay 必须大于 0")
