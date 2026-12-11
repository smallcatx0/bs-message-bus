package envelope

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNew(t *testing.T) {
	before := time.Now().UnixMilli()
	e := New("order", "created", []byte(`{"order_id":1}`))
	after := time.Now().UnixMilli()

	assert.Len(t, e.MsgID, 26, "msg_id 应为规范化 ULID")
	assert.Len(t, e.TraceID, 26)
	assert.NotEqual(t, e.MsgID, e.TraceID)
	assert.Equal(t, "order", e.Topic)
	assert.Equal(t, "created", e.Tag)
	assert.Equal(t, KindBusiness, e.Kind)
	assert.GreaterOrEqual(t, e.Timestamp, before)
	assert.LessOrEqual(t, e.Timestamp, after)
	assert.NotNil(t, e.Payload)
}

func TestEncodeDecode_Roundtrip(t *testing.T) {
	src := New("order", "created", []byte(`{"order_id":123}`))
	src.Source = "order-svc"
	src.BizKey = "order_123"
	src.Headers = map[string]string{"app": "order-svc", "region": "cn-north"}

	data, err := Encode(src)
	require.NoError(t, err)

	got, err := Decode(data)
	require.NoError(t, err)
	assert.Equal(t, src, got)
}

func TestDecode_BinlogEnvelope(t *testing.T) {
	// binlog 场景：确定性位点键 + BinlogEvent 负载，M3 前仅验证 schema 流转合法
	ev := BinlogEvent{
		DB: "shop", Table: "orders", EventType: "UPDATE",
		After: json.RawMessage(`{"id":1}`), PK: "1",
		GTID: "3E11FA47-71CA-11E2-9E33-C80AA9429562:1-5",
	}
	body, err := json.Marshal(ev)
	require.NoError(t, err)

	src := &Envelope{
		MsgID:     BinlogCoordPrefix + "3E11FA47-71CA-11E2-9E33-C80AA9429562:5",
		TraceID:   "t-1",
		Topic:     "shop.orders",
		Source:    "canal",
		Kind:      KindBinlog,
		Timestamp: time.Now().UnixMilli(),
		Payload:   body,
	}
	data, err := Encode(src)
	require.NoError(t, err)

	got, err := Decode(data)
	require.NoError(t, err)
	assert.Equal(t, src.MsgID, got.MsgID, "位点派生键重投时应稳定（豁免 ULID 校验）")

	var back BinlogEvent
	require.NoError(t, json.Unmarshal(got.Payload, &back))
	// Before 为 nil 时 JSON 往返会变 "null"（json.RawMessage 特性），逐字段比对
	assert.Equal(t, ev.DB, back.DB)
	assert.Equal(t, ev.Table, back.Table)
	assert.Equal(t, ev.EventType, back.EventType)
	assert.Equal(t, ev.After, back.After)
	assert.Equal(t, ev.PK, back.PK)
	assert.Equal(t, ev.GTID, back.GTID)
}

func TestDecode_Invalid(t *testing.T) {
	ok := New("order", "", nil)

	tests := []struct {
		name   string
		mutate func(e *Envelope)
	}{
		{"topic 为空", func(e *Envelope) { e.Topic = "" }},
		{"kind 未支持", func(e *Envelope) { e.Kind = "other" }},
		{"kind 缺失", func(e *Envelope) { e.Kind = "" }},
		{"msg_id 为空", func(e *Envelope) { e.MsgID = "" }},
		{"msg_id 非法格式", func(e *Envelope) { e.MsgID = "not-a-ulid" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := *ok
			tt.mutate(&e)
			data, err := json.Marshal(&e)
			require.NoError(t, err)
			_, err = Decode(data)
			assert.Error(t, err)
		})
	}

	t.Run("非 JSON 输入", func(t *testing.T) {
		_, err := Decode([]byte("{broken"))
		assert.Error(t, err)
	})
}

// TestULID_EncodeDecode 自实现 Crockford Base32 编解码互逆 + 严格拒绝非规范串。
func TestULID_EncodeDecode(t *testing.T) {
	id := newULID(time.Now())
	parsed, err := parseULID(id)
	require.NoError(t, err)
	assert.Equal(t, id, encodeULID(parsed), "encode/parse 应互逆")

	t.Run("长度非法", func(t *testing.T) {
		_, err := parseULID(id[:25])
		assert.Error(t, err)
	})
	t.Run("非法字符 I/L/O/U", func(t *testing.T) {
		bad := []byte(id)
		bad[3] = 'I'
		_, err := parseULID(string(bad))
		assert.Error(t, err)
	})
	t.Run("尾部补零位非0", func(t *testing.T) {
		// 26 字符承载 130bit，末字符低 3bit 恒为补零位；末字符奇数值（1,3,5…）
		// 会使补零位非 0，必被拒绝
		bad := []byte(id)
		bad[25] = '1'
		_, err := parseULID(string(bad))
		assert.Error(t, err)
	})
}

// TestULID_MonotonicSameMillisecond 同一时间戳内连续生成必须严格递增（同毫秒
// 熵自增保序）。
func TestULID_MonotonicSameMillisecond(t *testing.T) {
	fixed := time.Now()
	prev := newULID(fixed)
	for i := 0; i < 1000; i++ {
		next := newULID(fixed)
		assert.Greater(t, next, prev, "同毫秒内序列应严格递增")
		prev = next
	}
}

// TestULID_ClockRegression 时钟回拨沿用上次时间戳，不产生乱序。
func TestULID_ClockRegression(t *testing.T) {
	now := time.Now()
	high := newULID(now)
	low := newULID(now.Add(-time.Minute))
	assert.Greater(t, low, high, "回拨后应沿用上次时间戳继续自增，保持递增")
}

// TestNew_ConcurrentUnique 并发正确性：多 goroutine 同时生成不得出现重复
// msg_id/trace_id（幂等键唯一性是去重的前提，蓝本 §8）。
func TestNew_ConcurrentUnique(t *testing.T) {
	const goroutines, perG = 8, 200
	ids := make([][]string, goroutines)
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("goroutine panic: %v", r)
				}
			}()
			list := make([]string, 0, perG)
			for j := 0; j < perG; j++ {
				list = append(list, New("order", "", nil).MsgID)
			}
			ids[idx] = list
		}(i)
	}
	wg.Wait()

	seen := make(map[string]struct{}, goroutines*perG)
	for _, list := range ids {
		for _, id := range list {
			require.NotContains(t, seen, id, "并发生成出现重复 msg_id")
			seen[id] = struct{}{}
		}
	}
	assert.Len(t, seen, goroutines*perG)
}

// BenchmarkNew 热点路径：gateway 每条发布都会调用（规范 §6）。
func BenchmarkNew(b *testing.B) {
	for i := 0; i < b.N; i++ {
		New("order", "created", []byte(`{"order_id":123}`))
	}
}

func BenchmarkEncode(b *testing.B) {
	e := New("order", "created", []byte(`{"order_id":123,"amount":99.5}`))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Encode(e); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecode(b *testing.B) {
	data, err := Encode(New("order", "created", []byte(`{"order_id":123,"amount":99.5}`)))
	require.NoError(b, err)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Decode(data); err != nil {
			b.Fatal(err)
		}
	}
}
