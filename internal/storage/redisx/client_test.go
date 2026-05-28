package redisx

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestNew_RealRedis(t *testing.T) {
	addr := os.Getenv("IMAGE2_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set IMAGE2_TEST_REDIS_ADDR to run (e.g. 127.0.0.1:6379)")
	}
	c, err := New(Config{Addr: addr, DB: 0})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}
