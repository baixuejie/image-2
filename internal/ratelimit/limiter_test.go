package ratelimit

import (
	"context"
	"os"
	"testing"

	"github.com/redis/go-redis/v9"
)

func newTestClient(t *testing.T) *redis.Client {
	addr := os.Getenv("IMAGE2_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("IMAGE2_TEST_REDIS_ADDR not set")
	}
	return redis.NewClient(&redis.Options{Addr: addr, DB: 15})
}

func TestLimiter_AllowAndDeny(t *testing.T) {
	c := newTestClient(t)
	defer c.FlushDB(context.Background())
	l := New(c)

	for i := 0; i < 5; i++ {
		ok, _, err := l.Allow(context.Background(), 99, 600, 5)
		if err != nil || !ok {
			t.Fatalf("i=%d ok=%v err=%v", i, ok, err)
		}
	}
	ok, dim, err := l.Allow(context.Background(), 99, 600, 5)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if ok || dim != "rps" {
		t.Fatalf("expected deny rps, got ok=%v dim=%s", ok, dim)
	}
}

func TestLimiter_RPMRollsOver(t *testing.T) {
	c := newTestClient(t)
	defer c.FlushDB(context.Background())
	l := New(c)
	if ok, _, _ := l.Allow(context.Background(), 1, 2, 999); !ok {
		t.Fatal("first")
	}
	if ok, _, _ := l.Allow(context.Background(), 1, 2, 999); !ok {
		t.Fatal("second")
	}
	ok, dim, _ := l.Allow(context.Background(), 1, 2, 999)
	if ok || dim != "rpm" {
		t.Fatalf("expected deny rpm, got ok=%v dim=%s", ok, dim)
	}
}
