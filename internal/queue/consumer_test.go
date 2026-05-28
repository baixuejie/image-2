package queue

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestConsumer_RunDeliversAndAcks(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	c := NewConsumer(rdb, "image:queue", "workers")

	if err := c.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	// Calling EnsureGroup twice must be safe (BUSYGROUP swallowed).
	if err := c.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("ensure group again: %v", err)
	}

	if _, err := rdb.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "image:queue",
		Values: map[string]any{"task_id": "img_xyz"},
	}).Result(); err != nil {
		t.Fatalf("xadd: %v", err)
	}

	var (
		mu       sync.Mutex
		received []string
	)
	handler := func(_ context.Context, taskID string) error {
		mu.Lock()
		received = append(received, taskID)
		mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = c.Run(ctx, "worker-0", handler)
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		got := append([]string(nil), received...)
		mu.Unlock()
		if len(got) == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("did not receive entry, got=%v", got)
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	<-done

	pending, err := rdb.XPending(context.Background(), "image:queue", "workers").Result()
	if err != nil {
		t.Fatalf("xpending: %v", err)
	}
	if pending.Count != 0 {
		t.Errorf("PEL should be empty, got count=%d", pending.Count)
	}
}
