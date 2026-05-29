package callback

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

// TaskFinder is the read-only subset of the MySQL task repo the sender needs.
type TaskFinder interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
}

// RetryScheduler hands a delayed retry off to the persistent retry queue
// (Redis ZSET). Implemented by *RetryQueue.
type RetryScheduler interface {
	Schedule(ctx context.Context, taskID string, attempt int, readyAt time.Time) error
}

// Clock is injected so tests don't actually sleep between retries.
type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realSenderClock struct{}

func (realSenderClock) Now() time.Time        { return time.Now() }
func (realSenderClock) Sleep(d time.Duration) { time.Sleep(d) }

// DefaultBackoffs is the spec-mandated retry schedule for callback POSTs.
// Index i is the delay BEFORE attempt (i+2) — i.e. the gap after the
// initial attempt fails.
var DefaultBackoffs = []time.Duration{
	1 * time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
}

// Sender posts a single callback POST per invocation. On retriable
// failure it schedules the next attempt onto the retry ZSET (so the
// worker is freed immediately) and returns. The dispatcher republishes
// onto the live stream when the delay elapses.
type Sender struct {
	Tasks    TaskFinder
	Client   *http.Client
	Backoffs []time.Duration
	Clock    Clock
	Retry    RetryScheduler
}

// NewSender returns a Sender with the spec defaults applied. If client is
// nil, a 10s-timeout client is substituted. Retry must be set explicitly
// at wiring time — without it, retriable failures are dropped after one
// attempt (preserving the old "best-effort" semantics for tests that
// don't care about the retry path).
func NewSender(tasks TaskFinder, client *http.Client) *Sender {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &Sender{
		Tasks:    tasks,
		Client:   client,
		Backoffs: append([]time.Duration(nil), DefaultBackoffs...),
		Clock:    realSenderClock{},
	}
}

// buildEnvelope mirrors internal/api.wrapEnvelope so the callback body is
// byte-equivalent to GET /v1/tasks/:id. We deliberately do NOT import the api
// package to keep callback independent of HTTP concerns.
func buildEnvelope(t *task.Task) []byte {
	var payload []byte
	switch {
	case len(t.ResultPayload) > 0:
		payload = t.ResultPayload
	case len(t.ErrorPayload) > 0:
		payload = t.ErrorPayload
	}
	merged := map[string]any{}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &merged)
	}
	merged["task_id"] = t.ID
	merged["status"] = t.Status
	merged["created"] = t.CreatedAt.Unix()
	if _, ok := merged["data"]; !ok && len(t.ErrorPayload) == 0 {
		merged["data"] = []any{}
	}
	out, err := json.Marshal(merged)
	if err != nil {
		fallback, _ := json.Marshal(map[string]any{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
		return fallback
	}
	return out
}

// Send fetches the task, builds the envelope, signs it, then POSTs once.
// 2xx and 4xx are terminal; on retriable failure the next attempt is
// scheduled in Redis (returns immediately so the worker isn't blocked).
// Returns nil so the consumer XACKs — durability lives in MySQL.
func (s *Sender) Send(ctx context.Context, taskID string) error {
	return s.SendAttempt(ctx, taskID, 1)
}

// SendAttempt posts the callback for `attempt` (1-based). On a retriable
// failure with budget remaining, schedules attempt+1 onto the retry ZSET
// at now + Backoffs[attempt-1].
func (s *Sender) SendAttempt(ctx context.Context, taskID string, attempt int) error {
	if s.Clock == nil {
		s.Clock = realSenderClock{}
	}
	if len(s.Backoffs) == 0 {
		s.Backoffs = append([]time.Duration(nil), DefaultBackoffs...)
	}
	if s.Client == nil {
		s.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if attempt < 1 {
		attempt = 1
	}

	t, err := s.Tasks.GetByID(ctx, task.TaskID(taskID))
	if err != nil {
		return nil
	}
	if t.CallbackURL == "" {
		return nil
	}
	body := buildEnvelope(t)
	sig := Sign(t.CallbackSecret, body)

	ok, retriable := s.attempt(ctx, t.CallbackURL, body, sig)
	if ok || !retriable {
		return nil
	}
	// Retriable failure: hand off to the persistent retry queue if there's
	// budget left. Without a Retry scheduler wired, drop after one attempt.
	if attempt > len(s.Backoffs) {
		return nil
	}
	if s.Retry == nil {
		return nil
	}
	delay := s.Backoffs[attempt-1]
	readyAt := s.Clock.Now().Add(delay)
	_ = s.Retry.Schedule(ctx, taskID, attempt+1, readyAt)
	return nil
}

// attempt returns (ok, retriable). ok=true means a 2xx response. retriable
// is true for transport errors and 5xx; false for 4xx (we don't keep hammering
// a broken endpoint that's actively rejecting).
func (s *Sender) attempt(ctx context.Context, url string, body []byte, sig string) (bool, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return false, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "image-2-callback/1.0")
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		return false, true
	}
	defer resp.Body.Close()
	// Drain the body so connections can be reused.
	_, _ = bytes.NewBuffer(nil).ReadFrom(resp.Body)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return true, false
	}
	if resp.StatusCode >= 500 {
		return false, true
	}
	// 3xx/4xx: don't retry.
	return false, false
}
