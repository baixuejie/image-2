package callback

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

// TaskFinder is the read-only subset of the MySQL task repo the sender needs.
type TaskFinder interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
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
var DefaultBackoffs = []time.Duration{
	1 * time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
}

// Sender posts terminal task envelopes to user-provided callback URLs.
// Each POST is signed (when a secret is present) and retried per Backoffs.
type Sender struct {
	Tasks    TaskFinder
	Client   *http.Client
	Backoffs []time.Duration
	Clock    Clock
}

// NewSender returns a Sender with the spec defaults applied. If client is
// nil, a 10s-timeout client is substituted.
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

// Send fetches the task, builds the async envelope, signs the body, then POSTs
// to t.CallbackURL with up to len(Backoffs)+1 attempts. Network errors and 5xx
// responses are retried on the configured schedule. 2xx stops immediately.
// Send always returns nil after the final attempt so the queue consumer XACKs
// — durability of the terminal state lives in MySQL, not in the callback PEL.
func (s *Sender) Send(ctx context.Context, taskID string) error {
	if s.Clock == nil {
		s.Clock = realSenderClock{}
	}
	if len(s.Backoffs) == 0 {
		s.Backoffs = append([]time.Duration(nil), DefaultBackoffs...)
	}
	if s.Client == nil {
		s.Client = &http.Client{Timeout: 10 * time.Second}
	}

	t, err := s.Tasks.GetByID(ctx, task.TaskID(taskID))
	if err != nil {
		// Cannot rebuild the envelope — there's nothing useful to retry.
		return nil
	}
	if t.CallbackURL == "" {
		return nil
	}
	body := buildEnvelope(t)
	sig := Sign(t.CallbackSecret, body)

	attempts := len(s.Backoffs) + 1
	for i := 0; i < attempts; i++ {
		ok, retriable := s.attempt(ctx, t.CallbackURL, body, sig)
		if ok {
			return nil
		}
		if !retriable {
			return nil
		}
		if i >= len(s.Backoffs) {
			break
		}
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		s.Clock.Sleep(s.Backoffs[i])
	}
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
	// 3xx/4xx: don't retry, but log via returned err shape if needed.
	_ = fmt.Sprintf // keep fmt imported for future structured logging
	return false, false
}
