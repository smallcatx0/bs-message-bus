package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"message-bus/internal/envelope"
)

func TestOptions_Validate(t *testing.T) {
	base := Options{Endpoint: "127.0.0.1:8081", SendTimeout: 3 * time.Second, MaxAttempts: 3}

	tests := []struct {
		name    string
		mutate  func(o *Options)
		wantErr bool
	}{
		{"合法", func(o *Options) {}, false},
		{"Endpoint 空", func(o *Options) { o.Endpoint = "" }, true},
		{"SendTimeout 非正", func(o *Options) { o.SendTimeout = 0 }, true},
		{"MaxAttempts < 1", func(o *Options) { o.MaxAttempts = 0 }, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := base
			tt.mutate(&o)
			err := o.validate()
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestOptions_Validate_NotLeakSecret 校验错误信息不得包含凭据明文（规范 §2）。
func TestOptions_Validate_NotLeakSecret(t *testing.T) {
	o := Options{Endpoint: "secret-host:8081", AccessKey: "AK", AccessSecret: "SUPERSECRET", SendTimeout: -1, MaxAttempts: 3}
	err := o.validate()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "SUPERSECRET")
	assert.NotContains(t, err.Error(), "secret-host")
}

func TestFakeProducer_Send(t *testing.T) {
	f := NewFakeProducer()
	e := envelope.New("order", "created", []byte(`{"id":1}`))

	require.NoError(t, f.Send(context.Background(), e))
	sent := f.Sent()
	require.Len(t, sent, 1)
	assert.Equal(t, e.MsgID, sent[0].MsgID)
	assert.Equal(t, "order", sent[0].Topic)

	// 记录的是副本：后续修改原信封不应污染已记录
	e.Topic = "changed"
	assert.Equal(t, "order", f.Sent()[0].Topic)
}

func TestFakeProducer_SendErrInjection(t *testing.T) {
	f := NewFakeProducer()
	boom := errors.New("boom")
	f.SetSendErr(boom)

	assert.ErrorIs(t, f.Send(context.Background(), envelope.New("t", "", nil)), boom)
	assert.ErrorIs(t, f.SendDelayed(context.Background(), "retry", []byte("x"), time.Second), boom)
	assert.Empty(t, f.Sent(), "注入错误时不应记录")

	// 清除注入后恢复
	f.SetSendErr(nil)
	assert.NoError(t, f.Send(context.Background(), envelope.New("t", "", nil)))
}

func TestFakeProducer_SendDelayed_Drain(t *testing.T) {
	f := NewFakeProducer()
	base := time.Now()
	f.now = func() time.Time { return base }

	require.NoError(t, f.SendDelayed(context.Background(), "retry", []byte("body"), 2*time.Second))
	// delay<=0 非法
	assert.ErrorIs(t, f.SendDelayed(context.Background(), "retry", []byte("b"), 0), errInvalidDelay)
	assert.Equal(t, 1, f.DelayedCount())

	// 未到期：取出为空
	assert.Empty(t, f.DrainDelayed(base.Add(time.Second)))
	assert.Equal(t, 1, f.DelayedCount())

	// 到期：取出并移除
	got := f.DrainDelayed(base.Add(2 * time.Second))
	require.Len(t, got, 1)
	assert.Equal(t, "retry", got[0].Topic)
	assert.Equal(t, []byte("body"), got[0].Body)
	assert.True(t, got[0].AvailableAt.Equal(base.Add(2*time.Second)))
	assert.Equal(t, 0, f.DelayedCount())
}

func TestFakeProducer_Close(t *testing.T) {
	f := NewFakeProducer()
	require.NoError(t, f.Close())
	assert.True(t, f.Closed())

	// 关闭错误注入
	f2 := NewFakeProducer()
	boom := errors.New("close fail")
	f2.SetCloseErr(boom)
	assert.ErrorIs(t, f2.Close(), boom)
}
