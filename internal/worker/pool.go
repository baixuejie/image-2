package worker

import (
	"context"
	"fmt"
	"sync"
)

type Consumer interface {
	EnsureGroup(ctx context.Context) error
	Run(ctx context.Context, consumerName string, handler func(ctx context.Context, taskID string) error) error
}

type Pool struct {
	size       int
	mkConsumer func() Consumer
	handler    func(ctx context.Context, taskID string) error
}

func NewPool(size int, mkConsumer func() Consumer, handler func(ctx context.Context, taskID string) error) *Pool {
	return &Pool{size: size, mkConsumer: mkConsumer, handler: handler}
}

func (p *Pool) Start(ctx context.Context) error {
	if p.size <= 0 {
		p.size = 1
	}
	// EnsureGroup once via a fresh consumer; subsequent BUSYGROUP errors are
	// swallowed inside EnsureGroup itself.
	if err := p.mkConsumer().EnsureGroup(ctx); err != nil {
		return fmt.Errorf("ensure group: %w", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < p.size; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := p.mkConsumer()
			_ = c.Run(ctx, fmt.Sprintf("worker-%d", i), p.handler)
		}()
	}
	wg.Wait()
	return nil
}
