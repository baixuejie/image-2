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

func newSenderForTest(t *testing.T, finder TaskFinder, url string) (*Sender, *fakeSenderClock) {
	t.Helper()
	clk := &fakeSenderClock{now: time.Unix(1748428800, 0)}
	s := &Sender{
		Tasks:    finder,
		Client:   &http.Client{Timeout: 5 * time.Second},
		Backoffs: []time.Duration{1 * time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute},
		Clock:    clk,
	}
	_ = url
	return s, clk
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
	s, _ := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&callCount); got != 1 {
		t.Fatalf("expected 1 request, got %d", got)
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

func TestSender_Send_RetriesOn500ThenSucceeds(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_retry",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{"created":1,"data":[]}`),
		CallbackURL:   srv.URL,
	}
	s, clk := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("expected 3 requests, got %d", got)
	}
	if len(clk.Sleeps) != 2 {
		t.Fatalf("expected 2 sleeps, got %v", clk.Sleeps)
	}
	if clk.Sleeps[0] != 1*time.Second || clk.Sleeps[1] != 5*time.Second {
		t.Fatalf("sleep schedule = %v want [1s 5s]", clk.Sleeps)
	}
}

func TestSender_Send_GivesUpAfterAllRetriesAndSwallows(t *testing.T) {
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
		ErrorPayload: []byte(`{"error":{"type":"server_error","code":"upstream_error","message":"x"}}`),
		CallbackURL:  srv.URL,
	}
	s, clk := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send must return nil so consumer XACKs: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != int32(len(s.Backoffs)+1) {
		t.Fatalf("expected %d attempts, got %d", len(s.Backoffs)+1, got)
	}
	if len(clk.Sleeps) != len(s.Backoffs) {
		t.Fatalf("expected %d sleeps, got %d", len(s.Backoffs), len(clk.Sleeps))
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
	s, _ := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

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
