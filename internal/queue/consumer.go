package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Consumer struct {
	rdb    *redis.Client
	stream string
	group  string
}

func NewConsumer(rdb *redis.Client, stream, group string) *Consumer {
	return &Consumer{rdb: rdb, stream: stream, group: group}
}

type Handler func(ctx context.Context, taskID string) error

func (c *Consumer) EnsureGroup(ctx context.Context) error {
	if err := c.rdb.XGroupCreateMkStream(ctx, c.stream, c.group, "$").Err(); err != nil {
		if strings.Contains(err.Error(), "BUSYGROUP") {
			return nil
		}
		return err
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context, consumerName string, handler Handler) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: consumerName,
			Streams:  []string{c.stream, ">"},
			Count:    1,
			Block:    5 * time.Second,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			// Avoid hot-spinning on persistent errors.
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		for _, st := range streams {
			for _, msg := range st.Messages {
				taskID, _ := msg.Values["task_id"].(string)
				_ = handler(ctx, taskID)
				// Spec 6.3: in-memory retry already happened inside handler;
				// always XACK so the entry leaves the PEL. Reaper handles
				// crash-recovery via XAUTOCLAIM in Phase 4.
				_ = c.rdb.XAck(ctx, c.stream, c.group, msg.ID).Err()
			}
		}
	}
}
