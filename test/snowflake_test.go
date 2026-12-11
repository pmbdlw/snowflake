package snowflake_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pmbdlw/snowflake"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newGen(t *testing.T, c snowflake.Config) *snowflake.Generator {
	t.Helper()
	if c.Epoch.IsZero() {
		c.Epoch = epoch
	}
	g, err := snowflake.New(c)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func next(t *testing.T, g *snowflake.Generator) int64 {
	t.Helper()
	id, err := g.Next()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func fixed(at time.Time) func() time.Time { return func() time.Time { return at } }

func TestConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		c    snowflake.Config
		want error
	}{
		{"缺少纪元", snowflake.Config{}, snowflake.ErrInvalidConfig},
		{"位数过多", snowflake.Config{Epoch: epoch, NodeBits: 16, SeqBits: 16}, snowflake.ErrInvalidConfig},
		{"节点号为负", snowflake.Config{Epoch: epoch, Node: -1}, snowflake.ErrInvalidNode},
		{"节点号超出默认 10 位", snowflake.Config{Epoch: epoch, Node: 1024}, snowflake.ErrInvalidNode},
		{"节点号超出自定义位数", snowflake.Config{Epoch: epoch, Node: 32, NodeBits: 5}, snowflake.ErrInvalidNode},
		{"纪元晚于当前时间", snowflake.Config{Epoch: time.Now().Add(time.Hour)}, snowflake.ErrClockBeforeEpoch},
	}
	for _, tc := range cases {
		if _, err := snowflake.New(tc.c); !errors.Is(err, tc.want) {
			t.Errorf("%s：err = %v，want %v", tc.name, err, tc.want)
		}
	}
	for _, n := range []int64{0, 1023} {
		if _, err := snowflake.New(snowflake.Config{Epoch: epoch, Node: n}); err != nil {
			t.Errorf("node %d: %v", n, err)
		}
	}
}

func TestDefaultLayout(t *testing.T) {
	at := epoch.Add(1234 * time.Millisecond)
	g := newGen(t, snowflake.Config{Node: 513, Now: fixed(at)})
	if id, want := next(t, g), int64(1234)<<22|513<<12; id != want {
		t.Fatalf("id = %d, want %d", id, want)
	}
	if p := g.Decompose(next(t, g)); !p.Time.Equal(at) || p.Node != 513 || p.Seq != 1 {
		t.Fatalf("decompose = %+v", p)
	}
}

func TestCustomLayout(t *testing.T) {
	at := epoch.Add(99 * time.Millisecond)
	g := newGen(t, snowflake.Config{Node: 31, NodeBits: 5, SeqBits: 8, Now: fixed(at)})
	if id, want := next(t, g), int64(99)<<13|31<<8; id != want {
		t.Fatalf("id = %d, want %d", id, want)
	}
	if p := g.Decompose(next(t, g)); !p.Time.Equal(at) || p.Node != 31 || p.Seq != 1 {
		t.Fatalf("decompose = %+v", p)
	}
}

// 本毫秒的序列号用完后，等时钟进入下一毫秒，序列号从 0 重新开始。
func TestSequenceOverflowWaitsForNextMilli(t *testing.T) {
	var calls atomic.Int64
	g := newGen(t, snowflake.Config{Node: 1, Now: func() time.Time { // 每被读 5000 次前进 1 毫秒
		return epoch.Add(time.Duration(calls.Add(1)/5000) * time.Millisecond)
	}})
	var prev int64
	for i := 0; i < 4096+10; i++ {
		id := next(t, g)
		if id <= prev {
			t.Fatalf("#%d 不递增：%d <= %d", i, id, prev)
		}
		prev = id
		p := g.Decompose(id)
		switch {
		case i < 4096 && (!p.Time.Equal(epoch) || p.Seq != int64(i)):
			t.Fatalf("#%d = %+v，应在第 0 毫秒、序列号 %d", i, p, i)
		case i == 4096 && (!p.Time.After(epoch) || p.Seq != 0):
			t.Fatalf("#4096 = %+v，应进入下一毫秒、序列号 0", p)
		}
	}
}

// 时钟往回走时，ID 仍然递增（沿用上一毫秒）。
func TestClockBackwardStaysMonotonic(t *testing.T) {
	var mu sync.Mutex
	now := epoch.Add(time.Second)
	g := newGen(t, snowflake.Config{Node: 2, Now: func() time.Time { mu.Lock(); defer mu.Unlock(); return now }})
	a := next(t, g)
	mu.Lock()
	now = now.Add(-500 * time.Millisecond)
	mu.Unlock()
	b := next(t, g)
	pa, pb := g.Decompose(a), g.Decompose(b)
	if b <= a || !pb.Time.Equal(pa.Time) || pb.Seq != pa.Seq+1 {
		t.Fatalf("回拨后 a=%+v b=%+v", pa, pb)
	}
}

func TestClockErrors(t *testing.T) {
	var mu sync.Mutex
	now := epoch
	g := newGen(t, snowflake.Config{Node: 3, Now: func() time.Time { mu.Lock(); defer mu.Unlock(); return now }})
	set := func(at time.Time) { mu.Lock(); now = at; mu.Unlock() }

	set(epoch.Add(-time.Hour))
	if _, err := g.Next(); !errors.Is(err, snowflake.ErrClockBeforeEpoch) {
		t.Fatalf("早于纪元：err = %v", err)
	}
	set(epoch.Add(time.Duration(1<<41) * time.Millisecond)) // 默认布局时间戳 41 位
	if _, err := g.Next(); !errors.Is(err, snowflake.ErrTimeExhausted) {
		t.Fatalf("时间戳用尽：err = %v", err)
	}
}

func TestConcurrentUnique(t *testing.T) {
	g := newGen(t, snowflake.Config{Node: 1023})
	const workers, each = 8, 20000
	results := make([][]int64, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids := make([]int64, each)
			for i := range ids {
				id, err := g.Next()
				if err != nil {
					t.Error(err)
					return
				}
				ids[i] = id
			}
			results[w] = ids
		}()
	}
	wg.Wait()
	seen := make(map[int64]struct{}, workers*each)
	for w, ids := range results {
		for i, id := range ids {
			if i > 0 && id <= ids[i-1] {
				t.Fatalf("worker %d 第 %d 个不递增", w, i)
			}
			if _, dup := seen[id]; dup {
				t.Fatalf("重复 ID %d", id)
			}
			seen[id] = struct{}{}
			if p := g.Decompose(id); p.Node != 1023 {
				t.Fatalf("node = %d", p.Node)
			}
		}
	}
}

func TestNodeFromEnv(t *testing.T) {
	const name = "SNOWFLAKE_TEST_NODE"
	t.Setenv(name, "")
	if _, err := snowflake.NodeFromEnv(name); err == nil {
		t.Fatal("未设置时应报错")
	}
	t.Setenv(name, "abc")
	if _, err := snowflake.NodeFromEnv(name); err == nil {
		t.Fatal("非整数应报错")
	}
	t.Setenv(name, "7")
	if n, err := snowflake.NodeFromEnv(name); err != nil || n != 7 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func BenchmarkNext(b *testing.B) {
	g, err := snowflake.New(snowflake.Config{Epoch: epoch, Node: 1})
	if err != nil {
		b.Fatal(err)
	}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := g.Next(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
