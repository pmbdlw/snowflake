// Package snowflake 生成 64 位雪花 ID，可用作数据库主键。与具体项目无关：纪元、位分配、节点号都由调用方配置。
//
// 位布局（高位到低位）：1 位符号（恒为 0）+ 时间戳 + 节点号 + 序列号。
// 默认节点号 10 位（0–1023）、序列号 12 位（每节点每毫秒 4096 个），时间戳占剩下的 41 位（从纪元起约 69 年）。
//
//   - 同一时刻每个运行中的进程必须使用不同的节点号，否则会生成重复 ID；
//   - 同一个 Generator 生成的 ID 严格递增，不同节点之间大致按时间递增；
//   - 本毫秒的序列号用完后等到下一毫秒。
//
// 时间取“创建 Generator 时的系统时间 + 单调时钟流逝”，运行期间 NTP 回拨不会让 ID 回退或重复。
// 进程重启时如果系统时间比上次运行时还早（大幅回拨），仍可能与旧 ID 重复，所以部署时要先同步时钟再启动。
//
// 前端与外部 API 应把 ID 当十进制字符串传输（JavaScript 只能精确表示 2^53 以内的整数），
// Go 结构体字段加 `json:",string"` 即可。
package snowflake

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// 默认位分配。
const (
	DefaultNodeBits = 10
	DefaultSeqBits  = 12
)

// 错误。
var (
	ErrInvalidConfig    = errors.New("snowflake: 配置无效")
	ErrInvalidNode      = errors.New("snowflake: 节点号超出范围")
	ErrClockBeforeEpoch = errors.New("snowflake: 系统时间早于纪元，检查时钟")
	ErrTimeExhausted    = errors.New("snowflake: 时间戳位数已用尽")
)

// Config 是生成器的配置。Epoch 与位分配一旦用于生产就不能再改，否则会与已生成的 ID 冲突。
type Config struct {
	// Epoch 是时间戳的起点，必填，且不能晚于当前时间。建议取项目上线前的某个整点，如 2026-01-01T00:00:00Z。
	Epoch time.Time
	// Node 是节点号，范围 0 到 2^NodeBits-1。
	Node int64
	// NodeBits、SeqBits 为 0 时取默认值 10、12；两者之和不能超过 31（时间戳至少保留 32 位）。
	NodeBits uint
	SeqBits  uint
	// Now 是时钟，为空时用 time.Now；只在测试中替换。
	Now func() time.Time
}

// Generator 生成雪花 ID，并发安全。每个进程按节点号创建一个，全局共用。
type Generator struct {
	mu sync.Mutex

	epochMs   int64
	node      int64
	nodeBits  uint
	seqBits   uint
	maxSeq    int64
	maxTime   int64
	now       func() time.Time
	base      time.Time // 取时间的起点；time.Now 的结果带单调时钟读数，Sub 不受系统时间调整影响
	baseMs    int64     // base 距纪元的毫秒数
	lastMs    int64
	seq       int64
	nodeShift uint
	timeShift uint
}

// New 按配置创建生成器。
func New(c Config) (*Generator, error) {
	if c.Epoch.IsZero() {
		return nil, fmt.Errorf("%w：Epoch 必填", ErrInvalidConfig)
	}
	if c.NodeBits == 0 {
		c.NodeBits = DefaultNodeBits
	}
	if c.SeqBits == 0 {
		c.SeqBits = DefaultSeqBits
	}
	if c.NodeBits+c.SeqBits > 31 {
		return nil, fmt.Errorf("%w：NodeBits(%d)+SeqBits(%d) 超过 31", ErrInvalidConfig, c.NodeBits, c.SeqBits)
	}
	if maxNode := int64(1)<<c.NodeBits - 1; c.Node < 0 || c.Node > maxNode {
		return nil, fmt.Errorf("%w：%d 不在 0–%d 之间", ErrInvalidNode, c.Node, maxNode)
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	g := &Generator{
		epochMs:   c.Epoch.UnixMilli(),
		node:      c.Node,
		nodeBits:  c.NodeBits,
		seqBits:   c.SeqBits,
		maxSeq:    int64(1)<<c.SeqBits - 1,
		maxTime:   int64(1)<<(63-c.NodeBits-c.SeqBits) - 1,
		now:       c.Now,
		lastMs:    -1,
		nodeShift: c.SeqBits,
		timeShift: c.NodeBits + c.SeqBits,
	}
	g.base = g.now()
	g.baseMs = g.base.UnixMilli() - g.epochMs
	if g.baseMs < 0 {
		return nil, ErrClockBeforeEpoch
	}
	return g, nil
}

// NodeFromEnv 从环境变量读取节点号。未设置时报错而不是默认 0：多个实例都落到 0 会生成重复 ID。
func NodeFromEnv(name string) (int64, error) {
	v := os.Getenv(name)
	if v == "" {
		return 0, fmt.Errorf("snowflake: 未设置环境变量 %s（节点号，每个进程实例唯一）", name)
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("snowflake: %s=%q 不是整数", name, v)
	}
	return n, nil
}

// Node 返回节点号。
func (g *Generator) Node() int64 { return g.node }

// Next 生成下一个 ID。只有时钟早于纪元或时间戳位数用尽时返回错误。
func (g *Generator) Next() (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ms := g.millis()
	if ms < 0 {
		return 0, ErrClockBeforeEpoch
	}
	if ms < g.lastMs {
		// 时钟比上一次早：使用单调时钟时不会发生，只可能来自替换的时钟。沿用上一毫秒，保证递增。
		ms = g.lastMs
	}
	if ms == g.lastMs {
		g.seq = (g.seq + 1) & g.maxSeq
		if g.seq == 0 {
			// 本毫秒的序列号已用完，等到下一毫秒
			for ms <= g.lastMs {
				time.Sleep(100 * time.Microsecond)
				ms = g.millis()
			}
		}
	} else {
		g.seq = 0
	}
	if ms > g.maxTime {
		return 0, ErrTimeExhausted
	}
	g.lastMs = ms
	return ms<<g.timeShift | g.node<<g.nodeShift | g.seq, nil
}

func (g *Generator) millis() int64 {
	return g.baseMs + g.now().Sub(g.base).Milliseconds()
}

// Parts 是 ID 拆开后的各部分，用于排查问题。
type Parts struct {
	Time time.Time // UTC，精确到毫秒
	Node int64
	Seq  int64
}

// Decompose 按本生成器的纪元与位分配拆开一个 ID。
func (g *Generator) Decompose(id int64) Parts {
	return Parts{
		Time: time.UnixMilli(g.epochMs + id>>g.timeShift).UTC(),
		Node: id >> g.nodeShift & (int64(1)<<g.nodeBits - 1),
		Seq:  id & g.maxSeq,
	}
}
