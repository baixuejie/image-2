package upstream

import (
	"context"
	"sync"
	"testing"
	"time"
)

type limiterSettings struct {
	mu    sync.RWMutex
	limit int
}

func (s *limiterSettings) UpstreamConcurrencyLimit(_ context.Context) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.limit, nil
}

func (s *limiterSettings) set(limit int) {
	s.mu.Lock()
	s.limit = limit
	s.mu.Unlock()
}

func TestDynamicLimiterCapsConcurrentCalls(t *testing.T) {
	settings := &limiterSettings{limit: 2}
	limiter := NewDynamicLimiter(settings)
	var mu sync.Mutex
	current := 0
	maxSeen := 0
	release := make(chan struct{})

	run := func() {
		if err := limiter.Do(t.Context(), func(context.Context) error {
			mu.Lock()
			current++
			if current > maxSeen {
				maxSeen = current
			}
			mu.Unlock()
			<-release
			mu.Lock()
			current--
			mu.Unlock()
			return nil
		}); err != nil {
			t.Errorf("Do: %v", err)
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run()
		}()
	}
	time.Sleep(50 * time.Millisecond)
	for i := 0; i < 5; i++ {
		release <- struct{}{}
	}
	wg.Wait()
	if maxSeen > 2 {
		t.Fatalf("max concurrent = %d, want <= 2", maxSeen)
	}
}

func TestDynamicLimiterUsesUpdatedLimit(t *testing.T) {
	settings := &limiterSettings{limit: 1}
	limiter := NewDynamicLimiter(settings)
	settings.set(3)

	if got, err := limiter.Limit(t.Context()); err != nil || got != 3 {
		t.Fatalf("Limit = %d, %v; want 3, nil", got, err)
	}
}
