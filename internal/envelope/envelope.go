// Package envelope 统一消息模型（蓝本 §5）：生产、中心消费、Canal 三条流共用，
// 是「统一消息格式」的落点，位于依赖链最底层（蓝本 §6.10），不依赖任何 internal 包。
//
// 边界决策（D04-2）：
//   - 对外面收敛为 New/Encode/Decode 三函数 + 结构体字段直赋，Source/Kind/BizKey/
//     Headers 等由调用方组装时赋值，不提供链式变体；
//   - msg_id/trace_id 生成锁定 ULID（D04-1，蓝本 TODO 7）：时钟可排序、多实例
//     天然不冲突，避免雪花算法的 worker-id 注册中心依赖；
//   - binlog 确定性位点派生键（蓝本 §5.2 P0-1）属 M3 canal 解析职责，本包只
//     保留 BinlogEvent 结构定义；Decode 的 MsgID 格式校验豁免 binlog 派生键前缀。
package envelope

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// MessageKind 消息类型（蓝本 §5.1）。
type MessageKind string

const (
	KindBusiness MessageKind = "business"
	KindBinlog   MessageKind = "binlog"
)

// BinlogCoordPrefix binlog 确定性位点派生键前缀（蓝本 §5.2）。M3 落地前 Decode
// 仅按前缀豁免格式校验，派生逻辑在 canal.Parse，不在本包。
const BinlogCoordPrefix = "binlog:"

// Envelope 消息总线统一信封，贯穿生产→消费→回调全链路（蓝本 §5.1）。
type Envelope struct {
	MsgID     string            `json:"msg_id"`    // 全局唯一幂等键：business 为 ULID；binlog 为确定性位点派生键（见 BinlogCoordPrefix）
	TraceID   string            `json:"trace_id"`  // 链路追踪 ID，全链路透传（上游网关带入时由组装方覆写）
	Topic     string            `json:"topic"`     // 业务主题（canal 场景可为 db.table 派生）
	Tag       string            `json:"tag"`       // 二级过滤标签（可空）
	BizKey    string            `json:"biz_key"`   // 业务键（可选，用于查询/未来顺序分区）
	Source    string            `json:"source"`    // 来源：生产者应用名 或 "canal"
	Kind      MessageKind       `json:"kind"`      // 消息类型：business | binlog
	Timestamp int64             `json:"timestamp"` // 生产时间（Unix 毫秒）
	Headers   map[string]string `json:"headers"`   // 透传头（含回调需带的业务标识）
	Payload   []byte            `json:"payload"`   // 业务负载（JSON）；binlog 场景为 BinlogEvent 序列化
}

// BinlogEvent Canal 解析后的数据变更事件，Kind==binlog 时 Payload 的内容
// （蓝本 §5.2）。字段由 M3 canal.Parse 填充，本包只定义结构以锁定 JSON schema。
type BinlogEvent struct {
	DB         string          `json:"db"`
	Table      string          `json:"table"`
	EventType  string          `json:"event_type"` // INSERT | UPDATE | DELETE
	Before     json.RawMessage `json:"before"`     // 变更前镜像（UPDATE/DELETE 有值）
	After      json.RawMessage `json:"after"`      // 变更后镜像（INSERT/UPDATE 有值）
	PK         string          `json:"pk"`         // 主键值（幂等/查询/未来顺序键）
	ExecTime   int64           `json:"exec_time"`  // binlog 执行时间（Unix 秒）
	GTID       string          `json:"gtid"`       // 全局事务 ID（确定性幂等首选，Canal 未开 GTID 模式时为空）
	BinlogFile string          `json:"binlog_file"`
	BinlogPos  uint64          `json:"binlog_pos"`
	EventID    int64           `json:"event_id"` // Canal FlatMessage.id（兜底）
}

// New 创建 business 信封：自动填充 msg_id/trace_id（ULID）与 timestamp（Unix 毫秒）。
// trace_id 需透传上游网关带入值时，由调用方构造后直接覆写 TraceID 字段（D04-2）。
func New(topic, tag string, payload []byte) *Envelope {
	now := time.Now()
	return &Envelope{
		MsgID:     newULID(now),
		TraceID:   newULID(now),
		Topic:     topic,
		Tag:       tag,
		Kind:      KindBusiness,
		Timestamp: now.UnixMilli(),
		Payload:   payload,
	}
}

// ULID 生成：上游 github.com/oklog/ulid/v2 的唯一 v2 tag（v2.0.0）go.mod 路径
// 不合规、在 Go modules 下不可用，故自包含最小实现（D04-1 修订）：16 字节
// （10B 毫秒时间戳 + 6B 随机熵）Crockford Base32 编码，得 26 字符规范化串。
const crockfordAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// crockfordDecode Crockford Base32 解码表（大写；排除 I/L/O/U），255=非法字符。
var crockfordDecode = func() [256]byte {
	var m [256]byte
	for i := range m {
		m[i] = 0xFF
	}
	for i := 0; i < len(crockfordAlphabet); i++ {
		m[crockfordAlphabet[i]] = byte(i)
	}
	return m
}()

// 进程内幂等键状态：锁内读时间+熵、写上次值，保证同毫秒内熵不增则自增，
// 序列严格递增不重复（蓝本 §5.1 幂等键要求）；时钟回拨时沿用上次时间戳继续
// 自增（NTP 回拨真实可遇，不兜底会产生乱序/重复键）。
var (
	idMu        sync.Mutex
	lastMillis  uint64
	lastEntropy [10]byte
)

// newULID 以当前时间生成一个规范化 ULID。crypto/rand 失败即返回空串，由调用
// 方（New 后入队/校验）暴露而非静默降级（AGENTS.md 精简与抽象）。
func newULID(t time.Time) string {
	idMu.Lock()
	defer idMu.Unlock()

	millis := uint64(t.UnixMilli())
	if millis < lastMillis {
		millis = lastMillis
	}
	if millis == lastMillis {
		// 同毫秒内熵自增保序；80bit 熵溢出（需连续同毫秒生成 2^80 次）时自然回绕，
		// 概率可忽略，不写兜底（AGENTS.md 精简与抽象）
		incrementEntropy(&lastEntropy)
	} else {
		if _, err := rand.Read(lastEntropy[:]); err != nil {
			return ""
		}
	}
	lastMillis = millis

	var id [16]byte
	// 标准 ULID 布局：高 48bit（id[0:6]）毫秒时间戳 + 低 80bit（id[6:16]）熵，
	// 与其他语言 ULID 库互操作
	binary.BigEndian.PutUint32(id[0:4], uint32(millis>>16))
	binary.BigEndian.PutUint16(id[4:6], uint16(millis))
	copy(id[6:16], lastEntropy[:])
	return encodeULID(id)
}

// incrementEntropy 大端 +1（模 2^80 回绕）。
func incrementEntropy(e *[10]byte) {
	for i := len(e) - 1; i >= 0; i-- {
		e[i]++
		if e[i] != 0 {
			return
		}
	}
}

// encodeULID 16B → 26 字符 Crockford Base32（高位优先）：滑动窗口逐字节入窗，
// 每满 5bit 出一个字符，尾 3bit 补零成第 26 字符（与 parseULID 互逆）。
func encodeULID(id [16]byte) string {
	var out [26]byte
	// 步骤1：逐字节入窗，窗内高位满 5bit 即取字符并掩码保留残留低位
	var bits uint64
	acc := uint(0)
	pos := 0
	for i := 0; i < 16; i++ {
		bits = bits<<8 | uint64(id[i])
		acc += 8
		for acc >= 5 {
			acc -= 5
			out[pos] = crockfordAlphabet[bits>>acc]
			pos++
			bits &= 1<<acc - 1
		}
	}
	// 步骤2：128bit = 25 字符(125bit) + 3bit，残留 3bit 左移补零成末字符
	out[pos] = crockfordAlphabet[bits<<(5-acc)]
	return string(out[:])
}

// parseULID 严格解析 26 字符规范化 ULID → 16 字节（滑动窗口位布局与 encodeULID
// 互逆；尾部补零位必须为 0，拒绝非规范串）。
func parseULID(s string) ([16]byte, error) {
	var id [16]byte
	if len(s) != 26 {
		return id, errors.New("ULID 长度应为 26 字符")
	}
	// 步骤1：逐字符取 5bit 入缓冲，满 8bit 落一字节（高位优先）
	var buf uint32
	nbits := uint(0)
	pos := 0
	for i := 0; i < 26; i++ {
		v := crockfordDecode[s[i]]
		if v == 0xFF {
			return id, fmt.Errorf("ULID 含非法字符 %q", s[i])
		}
		buf = buf<<5 | uint32(v)
		nbits += 5
		if nbits >= 8 {
			nbits -= 8
			id[pos] = byte(buf >> nbits)
			pos++
			buf &= 1<<nbits - 1
		}
	}
	// 步骤2：128bit 只需 25.6 字符，最后 3bit 为补零位，非 0 即非规范编码
	//（nbits==3 时 buf 高位可能残留历史位移痕迹，只检查低 3bit）
	if buf&0x7 != 0 {
		return id, errors.New("ULID 尾部补零位非 0，非规范串")
	}
	return id, nil
}

// Encode 序列化为 MQ message body（蓝本 §5.3：Envelope 整体 JSON 编码）。
func Encode(e *Envelope) ([]byte, error) {
	data, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("信封编码失败 msg_id=%s: %w", e.MsgID, err)
	}
	return data, nil
}

// Decode 反序列化并做入站校验（边界层一次校验，进程内靠类型系统流转）。
// 校验口径：必填字段（msg_id/topic/kind）+ 幂等键格式。payload 为业务负载，
// 本包不解析、不校验其内容（中台不理解业务语义，蓝本 §1.4）。
func Decode(data []byte) (*Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, fmt.Errorf("信封解码失败: %w", err)
	}
	if err := e.validate(); err != nil {
		return nil, err
	}
	return &e, nil
}

// validate 入站合法性：缺失即拒绝，防止脏信封进入路由/幂等（msg_id 是幂等键，
// 格式错乱会让去重静默失效，蓝本 §8）。
func (e *Envelope) validate() error {
	if e.Topic == "" {
		return errors.New("信封非法: topic 为空")
	}
	if e.Kind != KindBusiness && e.Kind != KindBinlog {
		return fmt.Errorf("信封非法: kind=%q 未支持", e.Kind)
	}
	if e.MsgID == "" {
		return errors.New("信封非法: msg_id 为空")
	}
	// binlog 位点派生键（M3）按前缀豁免 ULID 长度校验；business 必须是 26 字符 ULID
	if !strings.HasPrefix(e.MsgID, BinlogCoordPrefix) {
		if _, err := parseULID(e.MsgID); err != nil {
			return fmt.Errorf("信封非法: msg_id=%q 非 ULID 或 %s 前缀位点键", e.MsgID, BinlogCoordPrefix)
		}
	}
	return nil
}
