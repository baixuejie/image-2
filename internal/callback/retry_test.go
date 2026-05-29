package callback

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestRedis(t *testing.T) (*redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb, mr
}

type capturingPublisher struct {
	calls []map[string]any
	err   error
}

func (p *capturingPublisher) PublishWith(_ context.Context, fields map[string]any) (string, error) {
	if p.err != nil {
		return "", p.err
	}
	cp := make(map[string]any, len(fields))
	maps.Copy(cp, fields)
	p.calls = append(p.calls, cp)
	return "0-1", nil
}

func TestRetryQueue_ScheduleWritesScoreAndMember(t *testing.T) {
	rdb, _ := newTestRedis(t)
	q := NewRetryQueueWithKey(rdb, "test:retry")
	ready := time.Unix(1748428800, 0)

	if err := q.Schedule(context.Background(), "img_1", 3, ready); err != nil {
		t.Fatalf("Schedule: %v", err)
	}

	zs, err := rdb.ZRangeWithScores(context.Background(), "test:retry", 0, -1).Result()
	if err != nil {
		t.Fatalf("ZRange: %v", err)
	}
	if len(zs) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(zs))
	}
	if zs[0].Member != "img_1#3" {
		t.Errorf("member = %q, want img_1#3", zs[0].Member)
	}
	if int64(zs[0].Score) != ready.UnixMilli() {
		t.Errorf("score = %v, want %v", zs[0].Score, ready.UnixMilli())
	}
}

func TestRetryQueue_ScheduleEmptyTaskIDFails(t *testing.T) {
	rdb, _ := newTestRedis(t)
	q := NewRetryQueueWithKey(rdb, "test:retry")
	if err := q.Schedule(context.Background(), "", 1, time.Now()); err == nil {
		t.Fatal("expected error for empty taskID")
	}
}

func TestDispatcher_DrainOnce_MovesDueEntries(t *testing.T) {
	rdb, _ := newTestRedis(t)
	q := NewRetryQueueWithKey(rdb, "test:retry")
	pub := &capturingPublisher{}
	now := time.Unix(1748428800, 0)

	if err := q.Schedule(context.Background(), "img_due", 2, now.Add(-1*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := q.Schedule(context.Background(), "img_future", 2, now.Add(1*time.Hour)); err != nil {
		t.Fatal(err)
	}

	d := &Dispatcher{Queue: q, Pub: pub, Tick: time.Second, Batch: 100, NowFunc: func() time.Time { return now }}
	moved, err := d.DrainOnce(context.Background())
	if err != nil {
		t.Fatalf("DrainOnce: %v", err)
	}
	if moved != 1 {
		t.Errorf("moved = %d, want 1", moved)
	}
	if len(pub.calls) != 1 {
		t.Fatalf("pub.calls = %d, want 1", len(pub.calls))
	}
	got := pub.calls[0]
	if got["task_id"] != "img_due" {
		t.Errorf("task_id = %v, want img_due", got["task_id"])
	}
	if got["attempt"] != "2" {
		t.Errorf("attempt = %v, want \"2\"", got["attempt"])
	}

	remaining, err := rdb.ZRangeWithScores(context.Background(), "test:retry", 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 1 || remaining[0].Member != "img_future#2" {
		t.Errorf("future entry should remain, got %v", remaining)
	}
}

func TestDispatcher_DrainOnce_PublishFailureRequeues(t *testing.T) {
	rdb, _ := newTestRedis(t)
	q := NewRetryQueueWithKey(rdb, "test:retry")
	pub := &capturingPublisher{err: errors.New("xadd boom")}
	now := time.Unix(1748428800, 0)

	if err := q.Schedule(context.Background(), "img_x", 4, now.Add(-1*time.Second)); err != nil {
		t.Fatal(err)
	}

	d := &Dispatcher{Queue: q, Pub: pub, Tick: time.Second, Batch: 100, NowFunc: func() time.Time { return now }}
	if _, err := d.DrainOnce(context.Background()); err == nil {
		t.Fatal("expected error from publish failure")
	}

	zs, err := rdb.ZRangeWithScores(context.Background(), "test:retry", 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(zs) != 1 || zs[0].Member != "img_x#4" {
		t.Fatalf("entry must be requeued, got %v", zs)
	}
	if int64(zs[0].Score) != now.UnixMilli() {
		t.Errorf("requeued score = %v, want %v (now)", zs[0].Score, now.UnixMilli())
	}
}

func TestDispatcher_DrainOnce_DropsMalformedMember(t *testing.T) {
	rdb, _ := newTestRedis(t)
	q := NewRetryQueueWithKey(rdb, "test:retry")
	pub := &capturingPublisher{}
	now := time.Unix(1748428800, 0)

	rdb.ZAdd(context.Background(), "test:retry", redis.Z{Score: float64(now.Add(-time.Second).UnixMilli()), Member: "nohash"})
	rdb.ZAdd(context.Background(), "test:retry", redis.Z{Score: float64(now.Add(-time.Second).UnixMilli()), Member: "ok#bad"})

	d := &Dispatcher{Queue: q, Pub: pub, Tick: time.Second, Batch: 100, NowFunc: func() time.Time { return now }}
	moved, err := d.DrainOnce(context.Background())
	if err != nil {
		t.Fatalf("DrainOnce: %v", err)
	}
	if moved != 0 {
		t.Errorf("moved = %d, want 0", moved)
	}
	if len(pub.calls) != 0 {
		t.Errorf("publisher must not be called for malformed members, got %v", pub.calls)
	}
	remaining, _ := rdb.ZRange(context.Background(), "test:retry", 0, -1).Result()
	if len(remaining) != 0 {
		t.Errorf("malformed entries should still be ZREM'd, got %v", remaining)
	}
}

func TestParseEntry(t *testing.T) {
	tests := []struct {
		in       string
		wantTID  string
		wantAtt  int
		wantFail bool
	}{
		{"img_1#2", "img_1", 2, false},
		{"img#with#hash#5", "img#with#hash", 5, false},
		{"nohash", "", 0, true},
		{"img#abc", "", 0, true},
	}
	for _, tc := range tests {
		got, err := parseEntry(tc.in)
		if tc.wantFail {
			if err == nil {
				t.Errorf("parseEntry(%q) = %+v, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseEntry(%q): %v", tc.in, err)
			continue
		}
		if got.TaskID != tc.wantTID || got.Attempt != tc.wantAtt {
			t.Errorf("parseEntry(%q) = {%q,%d}, want {%q,%d}", tc.in, got.TaskID, got.Attempt, tc.wantTID, tc.wantAtt)
		}
	}
}

func TestDispatcher_DrainOnce_RespectsBatch(t *testing.T) {
	rdb, _ := newTestRedis(t)
	q := NewRetryQueueWithKey(rdb, "test:retry")
	pub := &capturingPublisher{}
	now := time.Unix(1748428800, 0)
	for i := range 5 {
		if err := q.Schedule(context.Background(), "img_"+strconv.Itoa(i), 2, now.Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	d := &Dispatcher{Queue: q, Pub: pub, Tick: time.Second, Batch: 2, NowFunc: func() time.Time { return now }}
	moved, err := d.DrainOnce(context.Background())
	if err != nil {
		t.Fatalf("DrainOnce: %v", err)
	}
	if moved != 2 {
		t.Errorf("moved = %d, want 2", moved)
	}
	left, _ := rdb.ZCard(context.Background(), "test:retry").Result()
	if left != 3 {
		t.Errorf("remaining = %d, want 3", left)
	}
}
