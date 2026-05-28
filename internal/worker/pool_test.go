package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubConsumer struct {
	calls atomic.Int32
	taskID string
}

func (s *stubConsumer) EnsureGroup(_ context.Context) error { return nil }
func (s *stubConsumer) Run(ctx context.Context, name string, handler func(ctx context.Context, taskID string) error) error {
	if s.calls.Add(1) == 1 {
		_ = handler(ctx, s.taskID)
	}
	<-ctx.Done()
	return nil
}

func TestPool_StartRunsAllWorkers(t *testing.T) {
	stub := &stubConsumer{taskID: "img_abc"}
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

	p := NewPool(3, func() Consumer { return stub }, handler)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = p.Start(ctx)
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		got := append([]string(nil), received...)
		mu.Unlock()
		if len(got) >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("no handler call, got=%v", got)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if int(stub.calls.Load()) != 3 {
		t.Errorf("expected 3 worker Run() calls, got %d", stub.calls.Load())
	}
	cancel()
	<-done
}
