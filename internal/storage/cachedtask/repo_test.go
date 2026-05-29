package cachedtask

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/redis/go-redis/v9"
)

type fakeInner struct {
	tasks       map[task.TaskID]*task.Task
	getCalls    int
	insertCalls int
	updRun      int
	updSucc     int
	updFail     int
	incRetry    int
	getErr      error
}

func newFakeInner() *fakeInner {
	return &fakeInner{tasks: map[task.TaskID]*task.Task{}}
}

func (f *fakeInner) Insert(_ context.Context, t *task.Task) error {
	f.insertCalls++
	cp := *t
	f.tasks[t.ID] = &cp
	return nil
}
func (f *fakeInner) GetByID(_ context.Context, id task.TaskID) (*task.Task, error) {
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	t, ok := f.tasks[id]
	if !ok {
		return nil, errors.New("not found")
	}
	cp := *t
	return &cp, nil
}
func (f *fakeInner) UpdateRunning(_ context.Context, id task.TaskID, ts time.Time) error {
	f.updRun++
	t := f.tasks[id]
	t.Status = task.StatusRunning
	t.StartedAt = &ts
	return nil
}
func (f *fakeInner) UpdateSuccess(_ context.Context, id task.TaskID, body []byte, ts time.Time) error {
	f.updSucc++
	t := f.tasks[id]
	t.Status = task.StatusSuccess
	t.ResultPayload = body
	t.FinishedAt = &ts
	return nil
}
func (f *fakeInner) UpdateFailed(_ context.Context, id task.TaskID, body []byte, ts time.Time) error {
	f.updFail++
	t := f.tasks[id]
	t.Status = task.StatusFailed
	t.ErrorPayload = body
	t.FinishedAt = &ts
	return nil
}
func (f *fakeInner) IncrementRetry(_ context.Context, id task.TaskID) (int, error) {
	f.incRetry++
	t := f.tasks[id]
	t.RetryCount++
	return t.RetryCount, nil
}
func (f *fakeInner) ListPendingOrRunningSince(_ context.Context, _ time.Time) ([]task.TaskID, error) {
	return nil, nil
}

func setup(t *testing.T) (*Repo, *fakeInner, *redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	inner := newFakeInner()
	return New(inner, rdb, time.Hour), inner, rdb, mr
}

func TestRepo_GetByID_HitsInnerOnceThenCache(t *testing.T) {
	repo, inner, _, _ := setup(t)
	ctx := context.Background()
	id := task.TaskID("img_a")
	inner.tasks[id] = &task.Task{ID: id, APIKeyID: 1, Status: task.StatusPending, Type: task.TypeGeneration, CreatedAt: time.Unix(1700000000, 0).UTC()}

	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("first get: %v", err)
	}
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("second get: %v", err)
	}
	if inner.getCalls != 1 {
		t.Errorf("expected exactly 1 inner GetByID call, got %d", inner.getCalls)
	}
}

func TestRepo_Insert_PrimesCache(t *testing.T) {
	repo, inner, rdb, _ := setup(t)
	ctx := context.Background()
	tk := &task.Task{ID: "img_p", APIKeyID: 9, Status: task.StatusPending, Type: task.TypeGeneration, CreatedAt: time.Unix(1700000001, 0).UTC()}
	if err := repo.Insert(ctx, tk); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if inner.insertCalls != 1 {
		t.Fatalf("inner Insert count: %d", inner.insertCalls)
	}
	// Cache should be populated → GetByID should NOT call inner again.
	if _, err := repo.GetByID(ctx, tk.ID); err != nil {
		t.Fatalf("get: %v", err)
	}
	if inner.getCalls != 0 {
		t.Errorf("Insert should prime cache, but inner.GetByID was called %d times", inner.getCalls)
	}
	if got, _ := rdb.Get(ctx, cacheKey(tk.ID)).Result(); got == "" {
		t.Errorf("expected cache key set, got empty")
	}
}

func TestRepo_UpdateRunning_InvalidatesCache(t *testing.T) {
	repo, inner, rdb, _ := setup(t)
	ctx := context.Background()
	id := task.TaskID("img_r")
	inner.tasks[id] = &task.Task{ID: id, Status: task.StatusPending, Type: task.TypeGeneration, CreatedAt: time.Unix(1700000002, 0).UTC()}

	// Prime the cache.
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if got, _ := rdb.Get(ctx, cacheKey(id)).Result(); got == "" {
		t.Fatal("expected cache populated after prime")
	}

	if err := repo.UpdateRunning(ctx, id, time.Unix(1700000003, 0).UTC()); err != nil {
		t.Fatalf("update: %v", err)
	}
	if _, err := rdb.Get(ctx, cacheKey(id)).Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("expected cache invalidated, got err=%v", err)
	}

	// Next read goes through to inner and re-caches with new state.
	got, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("re-read: %v", err)
	}
	if got.Status != task.StatusRunning {
		t.Errorf("post-update status: got %s want running", got.Status)
	}
	if inner.getCalls != 2 {
		t.Errorf("expected 2 inner reads (prime + post-invalidate), got %d", inner.getCalls)
	}
}

func TestRepo_UpdateSuccessAndFailed_Invalidate(t *testing.T) {
	repo, inner, rdb, _ := setup(t)
	ctx := context.Background()
	id := task.TaskID("img_s")
	inner.tasks[id] = &task.Task{ID: id, Status: task.StatusRunning, Type: task.TypeGeneration, CreatedAt: time.Unix(1700000010, 0).UTC()}
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if err := repo.UpdateSuccess(ctx, id, []byte(`{"data":[]}`), time.Now()); err != nil {
		t.Fatalf("update success: %v", err)
	}
	if _, err := rdb.Get(ctx, cacheKey(id)).Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("UpdateSuccess should invalidate, got err=%v", err)
	}

	id2 := task.TaskID("img_f")
	inner.tasks[id2] = &task.Task{ID: id2, Status: task.StatusRunning, Type: task.TypeGeneration, CreatedAt: time.Unix(1700000011, 0).UTC()}
	if _, err := repo.GetByID(ctx, id2); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if err := repo.UpdateFailed(ctx, id2, []byte(`{"error":{}}`), time.Now()); err != nil {
		t.Fatalf("update failed: %v", err)
	}
	if _, err := rdb.Get(ctx, cacheKey(id2)).Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("UpdateFailed should invalidate, got err=%v", err)
	}
}

func TestRepo_IncrementRetry_Invalidates(t *testing.T) {
	repo, inner, rdb, _ := setup(t)
	ctx := context.Background()
	id := task.TaskID("img_inc")
	inner.tasks[id] = &task.Task{ID: id, Status: task.StatusPending, Type: task.TypeGeneration, RetryCount: 0, CreatedAt: time.Unix(1700000020, 0).UTC()}
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("prime: %v", err)
	}
	got, err := repo.IncrementRetry(ctx, id)
	if err != nil {
		t.Fatalf("inc: %v", err)
	}
	if got != 1 {
		t.Errorf("retry count: got %d want 1", got)
	}
	if _, err := rdb.Get(ctx, cacheKey(id)).Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("IncrementRetry should invalidate, got err=%v", err)
	}
}

func TestRepo_GetByID_PropagatesInnerError(t *testing.T) {
	repo, inner, _, _ := setup(t)
	inner.getErr = errors.New("db down")
	if _, err := repo.GetByID(context.Background(), "img_x"); err == nil {
		t.Fatal("expected error")
	}
}

func TestRepo_GetByID_DoesNotCacheCallbackSecret(t *testing.T) {
	repo, inner, rdb, _ := setup(t)
	ctx := context.Background()
	id := task.TaskID("img_sec")
	inner.tasks[id] = &task.Task{
		ID: id, Status: task.StatusPending, Type: task.TypeGeneration,
		CallbackSecret: "shhh-do-not-leak",
		CreatedAt:      time.Unix(1700000030, 0).UTC(),
	}
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("prime: %v", err)
	}
	raw, err := rdb.Get(ctx, cacheKey(id)).Result()
	if err != nil {
		t.Fatalf("cache get: %v", err)
	}
	if got := raw; got == "" || containsString(got, "shhh-do-not-leak") {
		t.Errorf("CallbackSecret leaked into cache: %s", got)
	}
	got, err := repo.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.CallbackSecret != "" {
		t.Errorf("decoded task surfaced cached secret: %q", got.CallbackSecret)
	}
}

func TestRepo_GetByID_TTLApplied(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	inner := newFakeInner()
	repo := New(inner, rdb, 5*time.Second)
	ctx := context.Background()
	id := task.TaskID("img_ttl")
	inner.tasks[id] = &task.Task{ID: id, Status: task.StatusPending, Type: task.TypeGeneration, CreatedAt: time.Unix(1700000040, 0).UTC()}
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("prime: %v", err)
	}
	mr.FastForward(6 * time.Second)
	if _, err := rdb.Get(ctx, cacheKey(id)).Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("expected expired key, err=%v", err)
	}
	// Subsequent read goes back through to inner.
	prevGets := inner.getCalls
	if _, err := repo.GetByID(ctx, id); err != nil {
		t.Fatalf("post-expiry: %v", err)
	}
	if inner.getCalls != prevGets+1 {
		t.Errorf("post-expiry should hit inner; before=%d after=%d", prevGets, inner.getCalls)
	}
}

func containsString(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
