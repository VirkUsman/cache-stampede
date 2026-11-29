package cachet_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/usmanvirk/cache-stampede/internal/cachet"
)

// gatedStore wraps Memory and holds one chosen Get after it has read the
// store, so a test can line up the exact interleaving it wants.
type gatedStore struct {
	*cachet.Memory
	held    atomic.Bool
	read    chan struct{} // closed when the held Get has read its miss
	release chan struct{} // the held Get returns when this closes
}

type holdKey struct{}

// Get holds the first read made with a context carrying holdKey.
func (g *gatedStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, ok, err := g.Memory.Get(ctx, key)
	if ctx.Value(holdKey{}) != nil && g.held.CompareAndSwap(false, true) {
		close(g.read)
		<-g.release
	}
	return v, ok, err
}

// TestMissDuringCompletionDoesNotCallTheOriginAgain is the 51st origin call
// from the 50 key run, reduced to two callers. B reads the store while A's
// origin call is running and gets a miss. A then writes the value, leaves
// the in-flight table and returns. Only then does B reach the collapse
// group: nothing is in flight for the key, so before the fix B became a new
// leader and called the origin a second time for a value that was already in
// the cache. The leader now reads the store once more before calling out.
func TestMissDuringCompletionDoesNotCallTheOriginAgain(t *testing.T) {
	store := &gatedStore{Memory: cachet.NewMemory(), read: make(chan struct{}), release: make(chan struct{})}
	var calls atomic.Int64
	originGo := make(chan struct{})
	c := &cachet.Cache{
		Store: store, TTL: time.Minute,
		Origin: func(ctx context.Context, key string) ([]byte, error) {
			if calls.Add(1) == 1 {
				<-originGo
			}
			return []byte("v"), nil
		},
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c.Get(ctx, "k") }() // A: miss, leads, origin blocks
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	ctxB := context.WithValue(ctx, holdKey{}, true)
	go func() { defer wg.Done(); c.Get(ctxB, "k") }() // B: miss, held after the read
	<-store.read
	close(originGo) // A writes the value and leaves the group
	for c.Stats().OriginCalls.Load() == 1 && store.Len() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // let A finish its cleanup
	close(store.release)              // B now enters the group with nothing in flight
	wg.Wait()

	if n := calls.Load(); n != 1 {
		t.Fatalf("origin called %d times for one key; the second caller missed only because it read before the first one's write", n)
	}
}
