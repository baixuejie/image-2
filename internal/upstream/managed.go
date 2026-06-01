package upstream

import (
	"context"
	"net/http"
	"sync"
	"time"
)

type EndpointSettings interface {
	UpstreamBaseURL(ctx context.Context) (string, error)
}

type ConcurrencySettings interface {
	UpstreamConcurrencyLimit(ctx context.Context) (int, error)
}

type ManagedClient struct {
	settings EndpointSettings
	timeout  time.Duration
	apiKey   string
}

func NewManagedClient(settings EndpointSettings, timeout time.Duration) *ManagedClient {
	return &ManagedClient{settings: settings, timeout: timeout}
}

func (c *ManagedClient) WithAPIKey(apiKey string) *ManagedClient {
	return &ManagedClient{settings: c.settings, timeout: c.timeout, apiKey: apiKey}
}

func (c *ManagedClient) Generate(ctx context.Context, req GenerateRequest) (*GenerateResponse, error) {
	client, err := c.client(ctx)
	if err != nil {
		return nil, err
	}
	return client.Generate(ctx, req)
}

func (c *ManagedClient) Edit(ctx context.Context, req EditRequest) (*GenerateResponse, error) {
	client, err := c.client(ctx)
	if err != nil {
		return nil, err
	}
	return client.Edit(ctx, req)
}

func (c *ManagedClient) client(ctx context.Context) (*Client, error) {
	baseURL, err := c.settings.UpstreamBaseURL(ctx)
	if err != nil {
		return nil, err
	}
	return &Client{baseURL: baseURL, apiKey: c.apiKey, hc: &http.Client{Timeout: c.timeout}}, nil
}

type DynamicLimiter struct {
	settings ConcurrencySettings
	mu       sync.Mutex
	cond     *sync.Cond
	inFlight int
}

func NewDynamicLimiter(settings ConcurrencySettings) *DynamicLimiter {
	l := &DynamicLimiter{settings: settings}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *DynamicLimiter) Limit(ctx context.Context) (int, error) {
	limit, err := l.settings.UpstreamConcurrencyLimit(ctx)
	if err != nil {
		return 0, err
	}
	if limit <= 0 {
		limit = 1
	}
	return limit, nil
}

func (l *DynamicLimiter) Do(ctx context.Context, fn func(context.Context) error) error {
	if err := l.acquire(ctx); err != nil {
		return err
	}
	defer l.release()
	return fn(ctx)
}

func (l *DynamicLimiter) acquire(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		limit, err := l.Limit(ctx)
		if err != nil {
			return err
		}
		if l.inFlight < limit {
			l.inFlight++
			return nil
		}
		done := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				l.mu.Lock()
				l.cond.Broadcast()
				l.mu.Unlock()
			case <-done:
			}
		}()
		l.cond.Wait()
		close(done)
	}
}

func (l *DynamicLimiter) release() {
	l.mu.Lock()
	l.inFlight--
	l.cond.Broadcast()
	l.mu.Unlock()
}
