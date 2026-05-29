package worker

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/baixuejie/image-2/internal/queue"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
)

type fakeRecoveryRepo struct {
	mu       sync.Mutex
	retries  map[task.TaskID]int
	failed   map[task.TaskID][]byte
	missing  map[task.TaskID]bool
	listResp []task.TaskID
}

func newFakeRecoveryRepo() *fakeRecoveryRepo {
	return &fakeRecoveryRepo{
		retries: map[task.TaskID]int{},
		failed:  map[task.TaskID][]byte{},
		missing: map[task.TaskID]bool{},
	}
}

func (f *fakeRecoveryRepo) IncrementRetry(_ context.Context, id task.TaskID) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.missing[id] {
		return 0, mysqlrepo.ErrTaskNotFound
	}
	f.retries[id]++
	return f.retries[id], nil
}

func (f *fakeRecoveryRepo) UpdateFailed(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed[id] = append([]byte(nil), body...)
	return nil
}

func (f *fakeRecoveryRepo) ListPendingOrRunningSince(_ context.Context, _ time.Time) ([]task.TaskID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]task.TaskID, len(f.listResp))
	copy(out, f.listResp)
	return out, nil
}

type fakeProducer struct {
	mu        sync.Mutex
	published []string
	err       error
}

func (p *fakeProducer) Publish(_ context.Context, taskID string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return "", p.err
	}
	p.published = append(p.published, taskID)
	return "1-0", nil
}

func (p *fakeProducer) snapshot() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.published))
	copy(out, p.published)
	return out
}

type spyAcker struct {
	mu   sync.Mutex
	acks [][]string
}

func (s *spyAcker) XAck(_ context.Context, stream, group string, ids ...string) *redis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := append([]string{stream, group}, ids...)
	s.acks = append(s.acks, entry)
	cmd := redis.NewIntCmd(context.Background())
	cmd.SetVal(int64(len(ids)))
	return cmd
}

func (s *spyAcker) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.acks)
}

type queuedClaim struct {
	msgIDs  []string
	taskIDs []string
}

type fakeClaimer struct {
	mu     sync.Mutex
	queue  []queuedClaim
	calls  int
	errOn  int
	errVal error
}

func (c *fakeClaimer) ClaimOnce(_ context.Context, _ int64) ([]string, []string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.errOn > 0 && c.calls == c.errOn {
		return nil, nil, c.errVal
	}
	if len(c.queue) == 0 {
		return nil, nil, nil
	}
	q := c.queue[0]
	c.queue = c.queue[1:]
	return q.msgIDs, q.taskIDs, nil
}

func TestReaperHandler_RepublishesUnderBudget(t *testing.T) {
	repo := newFakeRecoveryRepo()
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	if err := h(context.Background(), "1-0", "img_under"); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if got := prod.snapshot(); len(got) != 1 || got[0] != "img_under" {
		t.Errorf("publisher = %v want [img_under]", got)
	}
	if ack.count() != 1 {
		t.Errorf("xack count = %d want 1", ack.count())
	}
	if len(repo.failed) != 0 {
		t.Errorf("UpdateFailed should not be called: %v", repo.failed)
	}
}

func TestReaperHandler_FailsAtBudget(t *testing.T) {
	repo := newFakeRecoveryRepo()
	repo.retries["img_over"] = 3 // next IncrementRetry returns 4
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	if err := h(context.Background(), "2-0", "img_over"); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if got := prod.snapshot(); len(got) != 0 {
		t.Errorf("publisher should not fire over budget: %v", got)
	}
	if ack.count() != 1 {
		t.Errorf("xack count = %d want 1", ack.count())
	}
	body, ok := repo.failed[task.TaskID("img_over")]
	if !ok {
		t.Fatalf("UpdateFailed not called; got %v", repo.failed)
	}
	if !bytes.Contains(body, []byte("retry_budget_exceeded")) {
		t.Errorf("error body missing code: %s", body)
	}
}

func TestReaperHandler_DropsMissingTask(t *testing.T) {
	repo := newFakeRecoveryRepo()
	repo.missing[task.TaskID("img_gone")] = true
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	if err := h(context.Background(), "3-0", "img_gone"); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if got := prod.snapshot(); len(got) != 0 {
		t.Errorf("publisher should not fire on missing: %v", got)
	}
	if ack.count() != 1 {
		t.Errorf("xack count = %d want 1", ack.count())
	}
	if len(repo.failed) != 0 {
		t.Errorf("UpdateFailed should not be called: %v", repo.failed)
	}
}

type errRepo struct{ fakeRecoveryRepo }

func (e *errRepo) IncrementRetry(_ context.Context, _ task.TaskID) (int, error) {
	return 0, errors.New("db kaboom")
}

func TestReaperHandler_SkipsAckOnIncrementError(t *testing.T) {
	repo := &errRepo{fakeRecoveryRepo: *newFakeRecoveryRepo()}
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	err := h(context.Background(), "4-0", "img_x")
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if ack.count() != 0 {
		t.Errorf("xack count = %d want 0 (must leave PEL)", ack.count())
	}
	if got := prod.snapshot(); len(got) != 0 {
		t.Errorf("publisher should not fire: %v", got)
	}
}

func TestBootRecover_StopsAfterEmptyDrain(t *testing.T) {
	repo := newFakeRecoveryRepo()
	prod := &fakeProducer{}
	ack := &spyAcker{}
	claim := &fakeClaimer{queue: []queuedClaim{
		{msgIDs: []string{"a-0"}, taskIDs: []string{"img_drain"}},
	}}

	calls := 0
	handler := func(_ context.Context, msgID, taskID string) error {
		calls++
		return nil
	}
	if err := BootRecover(context.Background(), ack, repo, prod, claim, "image:queue", "workers", time.Now().Add(-time.Hour), handler); err != nil {
		t.Fatalf("boot recover: %v", err)
	}
	if calls != 1 {
		t.Errorf("handler calls = %d want 1", calls)
	}
	if claim.calls < 2 {
		t.Errorf("claimer calls = %d want >=2 (drain + empty)", claim.calls)
	}
}

func TestBootRecover_ReclaimsAndReconciles(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	if err := rdb.XGroupCreateMkStream(ctx, "image:queue", "workers", "$").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}
	if _, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: "image:queue", Values: map[string]any{"task_id": "img_a"}}).Result(); err != nil {
		t.Fatalf("xadd a: %v", err)
	}
	if _, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: "image:queue", Values: map[string]any{"task_id": "img_b"}}).Result(); err != nil {
		t.Fatalf("xadd b: %v", err)
	}
	if _, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    "workers",
		Consumer: "dead-worker",
		Streams:  []string{"image:queue", ">"},
		Count:    10,
	}).Result(); err != nil {
		t.Fatalf("xreadgroup: %v", err)
	}

	repo := newFakeRecoveryRepo()
	repo.listResp = []task.TaskID{task.TaskID("img_extra")}
	prod := &fakeProducer{}

	claimer := queue.NewReaper(rdb, "image:queue", "workers", "boot-recover", 0)
	handler := ReaperHandler(repo, rdb, prod, "image:queue", "workers", 3)

	if err := BootRecover(ctx, rdb, repo, prod, claimer, "image:queue", "workers", time.Now().Add(-24*time.Hour), handler); err != nil {
		t.Fatalf("boot recover: %v", err)
	}

	got := prod.snapshot()
	want := map[string]bool{"img_a": false, "img_b": false, "img_extra": false}
	for _, id := range got {
		if _, ok := want[id]; ok {
			want[id] = true
		}
	}
	for id, seen := range want {
		if !seen {
			t.Errorf("expected republish of %s; published=%v", id, got)
		}
	}
}
