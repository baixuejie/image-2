package queue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestReaper_ClaimOnceReclaimsIdle(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	t0 := time.Now().UTC()
	mr.SetTime(t0)

	if err := rdb.XGroupCreateMkStream(ctx, "image:queue", "workers", "$").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}
	if _, err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: "image:queue",
		Values: map[string]any{"task_id": "img_stuck"},
	}).Result(); err != nil {
		t.Fatalf("xadd: %v", err)
	}
	streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    "workers",
		Consumer: "dead-worker",
		Streams:  []string{"image:queue", ">"},
		Count:    1,
	}).Result()
	if err != nil {
		t.Fatalf("xreadgroup: %v", err)
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		t.Fatalf("dead-worker did not receive entry")
	}

	// Advance idle time past min-idle so XAUTOCLAIM picks it up.
	mr.SetTime(t0.Add(20 * time.Minute))

	r := NewReaper(rdb, "image:queue", "workers", "reaper", 15*time.Minute)
	msgIDs, taskIDs, err := r.ClaimOnce(ctx, 10)
	if err != nil {
		t.Fatalf("claim once: %v", err)
	}
	if len(msgIDs) != 1 || len(taskIDs) != 1 {
		t.Fatalf("expected 1 reclaim, got msgs=%v tasks=%v", msgIDs, taskIDs)
	}
	if taskIDs[0] != "img_stuck" {
		t.Errorf("task = %q want img_stuck", taskIDs[0])
	}
	if msgIDs[0] == "" {
		t.Errorf("empty msg id")
	}
}

func TestReaper_RunStopsOnContext(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	if err := rdb.XGroupCreateMkStream(context.Background(), "image:queue", "workers", "$").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}

	r := NewReaper(rdb, "image:queue", "workers", "reaper", 15*time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx, 10*time.Millisecond, func(_ context.Context, _, _ string) error { return nil })
	}()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run returned err: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after ctx cancel")
	}
}
