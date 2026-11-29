package cachet_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/usmanvirk/cache-stampede/internal/cachet"
)

// Ten replicas share one Redis. Collapsing is per process, so the origin
// sees at most one call per replica rather than one per caller, which is
// the trade the README describes. This measures it against a real Redis.
func TestTenReplicasCallTheOriginAtMostTenTimes(t *testing.T) {
	r := redisStore(t)
	k := key(t)
	var calls atomic.Int64
	origin := func(ctx context.Context, _ string) ([]byte, error) {
		calls.Add(1)
		time.Sleep(60 * time.Millisecond)
		return []byte("v"), nil
	}
	const replicas, perReplica = 10, 200
	caches := make([]*cachet.Cache, replicas)
	for i := range caches {
		caches[i] = &cachet.Cache{Store: r, Origin: origin, TTL: time.Minute}
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	var bad atomic.Int64
	for _, c := range caches {
		for j := 0; j < perReplica; j++ {
			wg.Add(1)
			go func(c *cachet.Cache) {
				defer wg.Done()
				<-start
				if v, err := c.Get(context.Background(), k); err != nil || string(v) != "v" {
					bad.Add(1)
				}
			}(c)
		}
	}
	close(start)
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("%d callers got a wrong answer", bad.Load())
	}
	if n := calls.Load(); n < 1 || n > replicas {
		t.Fatalf("2000 callers on %d replicas made %d origin calls, want 1..%d", replicas, n, replicas)
	}
	t.Logf("2000 callers, %d replicas, %d origin calls", replicas, calls.Load())
}

// Redis that is not there at all. Every Get fails and every Set fails, and
// the caller must still get its value.
func TestRedisBeingUnreachableIsSlowNotBroken(t *testing.T) {
	r, err := cachet.NewRedis("redis://127.0.0.1:1/0") // nothing listens on port 1
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var calls atomic.Int64
	c := &cachet.Cache{Store: r, TTL: time.Minute, Origin: func(context.Context, string) ([]byte, error) {
		calls.Add(1)
		return []byte("still here"), nil
	}}
	for i := 0; i < 3; i++ {
		v, err := c.Get(context.Background(), "k")
		if err != nil || string(v) != "still here" {
			t.Fatalf("got %q, %v", v, err)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("with no cache every call should reach the origin, got %d", calls.Load())
	}
}

// Real clocks, real Redis expiry. A value past its logical TTL is served
// stale from Redis while the origin is down, then the error surfaces once
// the physical expiry has passed.
func TestStaleServingAndHardExpiryWithRealTime(t *testing.T) {
	r := redisStore(t)
	k := key(t)
	var down atomic.Bool
	var calls atomic.Int64
	c := &cachet.Cache{
		Store: r, TTL: 300 * time.Millisecond, StaleFor: 700 * time.Millisecond,
		Origin: func(context.Context, string) ([]byte, error) {
			calls.Add(1)
			if down.Load() {
				return nil, errors.New("origin down")
			}
			return []byte("fresh"), nil
		},
	}
	ctx := context.Background()
	if v, err := c.Get(ctx, k); err != nil || string(v) != "fresh" {
		t.Fatalf("first get: %q %v", v, err)
	}
	down.Store(true)

	time.Sleep(450 * time.Millisecond) // past TTL even with 10% jitter, inside the stale window
	v, err := c.Get(ctx, k)
	if err != nil || string(v) != "fresh" {
		t.Fatalf("stale window: got %q, %v", v, err)
	}
	c.Wait()
	if c.Stats().ServedStale.Load() == 0 {
		t.Fatal("expected a stale serve to be counted")
	}

	time.Sleep(1100 * time.Millisecond) // past TTL + StaleFor, Redis has dropped it
	if _, err := c.Get(ctx, k); err == nil {
		t.Fatal("after the physical expiry the origin error should surface")
	}
}

// Many different keys at once through Redis: no cross talk, one origin call
// per key.
func TestManyKeysThroughRedisCollapseIndependently(t *testing.T) {
	r := redisStore(t)
	prefix := key(t)
	var calls atomic.Int64
	c := &cachet.Cache{Store: r, TTL: time.Minute, Origin: func(_ context.Context, k string) ([]byte, error) {
		calls.Add(1)
		time.Sleep(30 * time.Millisecond)
		return []byte("val:" + k), nil
	}}
	const keys, per = 50, 40
	var wg sync.WaitGroup
	var bad atomic.Int64
	for i := 0; i < keys; i++ {
		for j := 0; j < per; j++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				k := prefix + ":" + string(rune('a'+i%26)) + string(rune('A'+i/26))
				v, err := c.Get(context.Background(), k)
				if err != nil || string(v) != "val:"+k {
					bad.Add(1)
				}
			}(i)
		}
	}
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("%d wrong answers", bad.Load())
	}
	if calls.Load() != keys {
		t.Fatalf("%d keys produced %d origin calls", keys, calls.Load())
	}
}
