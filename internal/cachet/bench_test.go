package cachet_test

import (
	"context"
	"testing"
	"time"

	"github.com/usmanvirk/cache-stampede/internal/cachet"
)

func okOrigin(context.Context, string) ([]byte, error) { return make([]byte, 256), nil }

// A hit on the in process store: the cost of the entry decode, the stale
// check and the early refresh dice roll.
func BenchmarkHitMemory(b *testing.B) {
	c := &cachet.Cache{Store: cachet.NewMemory(), Origin: okOrigin, TTL: time.Hour}
	ctx := context.Background()
	if _, err := c.Get(ctx, "k"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.Get(ctx, "k"); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// A hit through a real Redis over loopback (skipped without REDIS_URL).
func BenchmarkHitRedis(b *testing.B) {
	r := redisStoreB(b)
	c := &cachet.Cache{Store: r, Origin: okOrigin, TTL: time.Hour}
	ctx := context.Background()
	if _, err := c.Get(ctx, "bench:hit"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.Get(ctx, "bench:hit"); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// Cold key, fixed 5ms origin, 1000 concurrent callers per iteration. The
// number worth reading is origin-calls/op, which should be 1.
func BenchmarkColdKeyThousandCallers(b *testing.B) {
	var calls int64
	c := &cachet.Cache{Store: cachet.NewMemory(), TTL: time.Hour, Origin: func(context.Context, string) ([]byte, error) {
		calls++ // only ever one runner per key at a time
		time.Sleep(5 * time.Millisecond)
		return []byte("v"), nil
	}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := "cold:" + time.Now().Format("150405.000000000")
		done := make(chan struct{}, 1000)
		for j := 0; j < 1000; j++ {
			go func() { _, _ = c.Get(context.Background(), key); done <- struct{}{} }()
		}
		for j := 0; j < 1000; j++ {
			<-done
		}
	}
	b.ReportMetric(float64(calls)/float64(b.N), "origin-calls/op")
}
