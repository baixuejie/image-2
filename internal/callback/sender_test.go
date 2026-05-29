package callback

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

type stubFinder struct {
	t   *task.Task
	err error
}

func (s *stubFinder) GetByID(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return s.t, s.err
}

type fakeSenderClock struct {
	now    time.Time
	Sleeps []time.Duration
}

func (c *fakeSenderClock) Now() time.Time { return c.now }
func (c *fakeSenderClock) Sleep(d time.Duration) {
	c.Sleeps = append(c.Sleeps, d)
	c.now = c.now.Add(d)
}

type fakeRetryScheduler struct {
	calls []scheduledRetry
	err   error
}

type scheduledRetry struct {
	TaskID  string
	Attempt int
	ReadyAt time.Time
}

func (f *fakeRetryScheduler) Schedule(_ context.Context, taskID string, attempt int, readyAt time.Time) error {
	f.calls = append(f.calls, scheduledRetry{TaskID: taskID, Attempt: attempt, ReadyAt: readyAt})
	return f.err
}

func newSenderForTest(t *testing.T, finder TaskFinder, url string) (*Sender, *fakeSenderClock, *fakeRetryScheduler) {
	t.Helper()
	clk := &fakeSenderClock{now: time.Unix(1748428800, 0)}
	retry := &fakeRetryScheduler{}
	s := &Sender{
		Tasks:    finder,
		Client:   &http.Client{Timeout: 5 * time.Second},
		Backoffs: []time.Duration{1 * time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute},
		Clock:    clk,
		Retry:    retry,
	}
	_ = url
	return s, clk, retry
}

func TestSender_Send_Success_OneRequestSignedBody(t *testing.T) {
	var (
		gotSig    string
		gotBody   []byte
		callCount int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&callCount, 1)
		gotSig = r.Header.Get("X-Signature")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:             "img_ok",
		Status:         task.StatusSuccess,
		CreatedAt:      time.Unix(1748428800, 0),
		ResultPayload:  []byte(`{"created":1,"data":[{"url":"https://h/v1/files/img_x"}]}`),
		CallbackURL:    srv.URL,
		CallbackSecret: "topsecret",
	}
	s, _, retry := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&callCount); got != 1 {
		t.Fatalf("expected 1 request, got %d", got)
	}
	if len(retry.calls) != 0 {
		t.Errorf("2xx must not schedule retry, got %v", retry.calls)
	}
	if !strings.Contains(string(gotBody), `"task_id":"img_ok"`) {
		t.Fatalf("body missing task_id: %s", gotBody)
	}
	if gotSig == "" {
		t.Fatalf("X-Signature header missing")
	}
	mac := hmac.New(sha256.New, []byte("topsecret"))
	mac.Write(gotBody)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSig != want {
		t.Fatalf("signature mismatch:\n got %q\nwant %q", gotSig, want)
	}
}

func TestSender_Send_500SchedulesRetry(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_retry",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{"created":1,"data":[]}`),
		CallbackURL:   srv.URL,
	}
	s, clk, retry := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("Send must POST exactly once and offload retry to scheduler, got %d", got)
	}
	if len(clk.Sleeps) != 0 {
		t.Fatalf("Send must NOT block on sleep, got %v", clk.Sleeps)
	}
	if len(retry.calls) != 1 {
		t.Fatalf("expected 1 scheduled retry, got %v", retry.calls)
	}
	got := retry.calls[0]
	if got.TaskID != string(tk.ID) {
		t.Errorf("scheduled task_id = %q want %q", got.TaskID, tk.ID)
	}
	if got.Attempt != 2 {
		t.Errorf("scheduled attempt = %d want 2", got.Attempt)
	}
	wantReady := clk.now.Add(s.Backoffs[0])
	if !got.ReadyAt.Equal(wantReady) {
		t.Errorf("ready_at = %v want %v", got.ReadyAt, wantReady)
	}
}

func TestSender_SendAttempt_LastAttemptDropsAfterBudget(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:           "img_dead",
		Status:       task.StatusFailed,
		CreatedAt:    time.Unix(1748428800, 0),
		ErrorPayload: []byte(`{"error":{}}`),
		CallbackURL:  srv.URL,
	}
	s, _, retry := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	// Backoffs has 5 entries → final budgeted attempt is 6 (no further retry).
	if err := s.SendAttempt(context.Background(), string(tk.ID), len(s.Backoffs)+1); err != nil {
		t.Fatalf("SendAttempt: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 POST, got %d", got)
	}
	if len(retry.calls) != 0 {
		t.Errorf("budget exhausted: must NOT schedule another retry, got %v", retry.calls)
	}
}

func TestSender_Send_4xxNoRetryNoSchedule(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_4xx",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{}`),
		CallbackURL:   srv.URL,
	}
	s, _, retry := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 POST, got %d", got)
	}
	if len(retry.calls) != 0 {
		t.Errorf("4xx must not schedule retry, got %v", retry.calls)
	}
}

func TestSender_Send_NoSecretMeansNoSignatureHeader(t *testing.T) {
	gotSig := "x"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Signature")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_unsigned",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{"created":1,"data":[]}`),
		CallbackURL:   srv.URL,
	}
	s, _, _ := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if gotSig != "" {
		t.Fatalf("expected empty X-Signature, got %q", gotSig)
	}
}

func TestNewSender_AppliesDefaults(t *testing.T) {
	s := NewSender(&stubFinder{}, &http.Client{Timeout: time.Second})
	if len(s.Backoffs) != 5 {
		t.Fatalf("default backoffs len = %d", len(s.Backoffs))
	}
	want := []time.Duration{1 * time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}
	for i, d := range want {
		if s.Backoffs[i] != d {
			t.Fatalf("Backoffs[%d] = %v want %v", i, s.Backoffs[i], d)
		}
	}
	if s.Clock == nil {
		t.Fatal("Clock must default to non-nil")
	}
}

func TestSender_Send_NoRetrySchedulerDropsAfterOneAttempt(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_no_sched",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{}`),
		CallbackURL:   srv.URL,
	}
	s := NewSender(&stubFinder{t: tk}, &http.Client{Timeout: time.Second})
	// Retry stays nil → retriable failure should be dropped silently.
	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("expected 1 POST, got %d", got)
	}
}
