package publishpb

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// TestPublishRequest_ProtoRoundtrip 契约冒烟：字段编码/解码稳定，跨边界契约不漂移。
func TestPublishRequest_ProtoRoundtrip(t *testing.T) {
	src := &PublishRequest{
		Topic:   "order",
		Tag:     "created",
		BizKey:  "order_123",
		Headers: map[string]string{"app": "order-svc"},
		Payload: []byte(`{"order_id":123}`),
	}

	data, err := proto.Marshal(src)
	require.NoError(t, err)

	var got PublishRequest
	require.NoError(t, proto.Unmarshal(data, &got))
	assert.True(t, proto.Equal(src, &got))
}

// TestPublishRequest_JSONPayloadBase64 PHP SDK 面向的 protojson 下 payload 为 base64
// （蓝本 §6.3.2），锁定该 wire 约定。
func TestPublishRequest_JSONPayloadBase64(t *testing.T) {
	src := &PublishRequest{Topic: "order", Payload: []byte("hi")}
	out, err := protojson.Marshal(src)
	require.NoError(t, err)
	// "hi" 的 base64 = "aGk="
	assert.Contains(t, string(out), `"payload":"aGk="`)
}
