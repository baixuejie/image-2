// Package cachedtask wraps a task repo with a write-through Redis cache.
// The cache exists to absorb the GET /v1/tasks/{id} read load — once a
// task reaches a terminal state, every poll for that task returns the
// same row. Caching avoids hammering MySQL for those reads.
//
// Write semantics: invalidate-on-write. Every mutation deletes the key
// before returning. We deliberately don't write-through with the new
// state to keep update paths simple — the next reader pays one MySQL
// hit and refills the cache. The 1h TTL bounds staleness if a delete
// were ever lost (e.g. Redis crash mid-update).
//
// Security: CallbackSecret is intentionally stripped before serialization
// so the plaintext (post-Sealer.Open) is not duplicated into Redis. The
// callback sender, which is the only caller that needs the secret, must
// be wired against the inner repo, not the cache.
package cachedtask

import (
	"context"
	"encoding/json"
	"time"

	"github.com/baixuejie/image-2/internal/task"
	"github.com/redis/go-redis/v9"
)

// DefaultTTL is the entry expiry. 1h matches the spec.
const DefaultTTL = time.Hour

// Inner is the subset of mysql.TaskRepo this cache wraps. Pulling an
// interface here lets tests substitute a fake without spinning up MySQL.
type Inner interface {
	Insert(ctx context.Context, t *task.Task) error
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
	UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error
	UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error
	UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error
	IncrementRetry(ctx context.Context, id task.TaskID) (int, error)
	ListPendingOrRunningSince(ctx context.Context, since time.Time) ([]task.TaskID, error)
}

// Repo wraps Inner with a Redis cache keyed by task id.
type Repo struct {
	inner Inner
	rdb   *redis.Client
	ttl   time.Duration
}

// New returns a cache wrapping inner. ttl <= 0 falls back to DefaultTTL.
func New(inner Inner, rdb *redis.Client, ttl time.Duration) *Repo {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	return &Repo{inner: inner, rdb: rdb, ttl: ttl}
}

func cacheKey(id task.TaskID) string {
	return "image:task:" + string(id)
}

// cachedTask is the JSON shape we persist in Redis. It mirrors task.Task
// but omits CallbackSecret (see package doc) and uses pointer times to
// preserve "unset" semantics across the JSON round-trip.
type cachedTask struct {
	ID             task.TaskID   `json:"id"`
	APIKeyID       int64         `json:"api_key_id"`
	Status         task.Status   `json:"status"`
	Type           task.TaskType `json:"type"`
	RequestPayload []byte        `json:"request_payload,omitempty"`
	CallbackURL    string        `json:"callback_url,omitempty"`
	ResultPayload  []byte        `json:"result_payload,omitempty"`
	ErrorPayload   []byte        `json:"error_payload,omitempty"`
	CreatedAt      time.Time     `json:"created_at"`
	StartedAt      *time.Time    `json:"started_at,omitempty"`
	FinishedAt     *time.Time    `json:"finished_at,omitempty"`
	RetryCount     int           `json:"retry_count"`
}

func encode(t *task.Task) ([]byte, error) {
	return json.Marshal(cachedTask{
		ID: t.ID, APIKeyID: t.APIKeyID, Status: t.Status, Type: t.Type,
		RequestPayload: t.RequestPayload, CallbackURL: t.CallbackURL,
		ResultPayload: t.ResultPayload, ErrorPayload: t.ErrorPayload,
		CreatedAt: t.CreatedAt, StartedAt: t.StartedAt, FinishedAt: t.FinishedAt,
		RetryCount: t.RetryCount,
	})
}

func decode(b []byte) (*task.Task, error) {
	var c cachedTask
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	return &task.Task{
		ID: c.ID, APIKeyID: c.APIKeyID, Status: c.Status, Type: c.Type,
		RequestPayload: c.RequestPayload, CallbackURL: c.CallbackURL,
		ResultPayload: c.ResultPayload, ErrorPayload: c.ErrorPayload,
		CreatedAt: c.CreatedAt, StartedAt: c.StartedAt, FinishedAt: c.FinishedAt,
		RetryCount: c.RetryCount,
	}, nil
}

// Insert delegates and primes the cache so an immediate poll for the
// new task hits Redis.
func (r *Repo) Insert(ctx context.Context, t *task.Task) error {
	if err := r.inner.Insert(ctx, t); err != nil {
		return err
	}
	if buf, err := encode(t); err == nil {
		_ = r.rdb.Set(ctx, cacheKey(t.ID), buf, r.ttl).Err()
	}
	return nil
}

// GetByID reads through the cache. Cache miss falls back to inner and
// repopulates. Inner errors propagate; cache errors are logged-and-ignored
// (the source of truth is MySQL — Redis is never authoritative).
func (r *Repo) GetByID(ctx context.Context, id task.TaskID) (*task.Task, error) {
	if buf, err := r.rdb.Get(ctx, cacheKey(id)).Bytes(); err == nil {
		if t, derr := decode(buf); derr == nil {
			return t, nil
		}
		// Corrupt entry — drop and fall through to authoritative read.
		_ = r.rdb.Del(ctx, cacheKey(id)).Err()
	}
	t, err := r.inner.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if buf, err := encode(t); err == nil {
		_ = r.rdb.Set(ctx, cacheKey(id), buf, r.ttl).Err()
	}
	return t, nil
}

// invalidate drops the cached entry. Used on every successful mutation.
// Soft-failure on Redis: a missed delete is bounded by TTL.
func (r *Repo) invalidate(ctx context.Context, id task.TaskID) {
	_ = r.rdb.Del(ctx, cacheKey(id)).Err()
}

func (r *Repo) UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error {
	if err := r.inner.UpdateRunning(ctx, id, startedAt); err != nil {
		return err
	}
	r.invalidate(ctx, id)
	return nil
}

func (r *Repo) UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error {
	if err := r.inner.UpdateSuccess(ctx, id, resultJSON, finishedAt); err != nil {
		return err
	}
	r.invalidate(ctx, id)
	return nil
}

func (r *Repo) UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error {
	if err := r.inner.UpdateFailed(ctx, id, errorJSON, finishedAt); err != nil {
		return err
	}
	r.invalidate(ctx, id)
	return nil
}

func (r *Repo) IncrementRetry(ctx context.Context, id task.TaskID) (int, error) {
	n, err := r.inner.IncrementRetry(ctx, id)
	if err != nil {
		return 0, err
	}
	r.invalidate(ctx, id)
	return n, nil
}

func (r *Repo) ListPendingOrRunningSince(ctx context.Context, since time.Time) ([]task.TaskID, error) {
	return r.inner.ListPendingOrRunningSince(ctx, since)
}

// Compile-time check that *Repo satisfies Inner — i.e. it can be used
// anywhere the underlying repo is expected. Keep this in sync if Inner grows.
var _ Inner = (*Repo)(nil)
