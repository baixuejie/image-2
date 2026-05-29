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

func (c *Consumer) EnsureGroup(ctx context.Context) error {
	if err := c.rdb.XGroupCreateMkStream(ctx, c.stream, c.group, "$").Err(); err != nil {
		if strings.Contains(err.Error(), "BUSYGROUP") {
			return nil
		}
		return err
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context, consumerName string, handler func(ctx context.Context, taskID string) error) error {
	return c.RunWithFields(ctx, consumerName, func(ctx context.Context, fields map[string]any) error {
		taskID, _ := fields["task_id"].(string)
		return handler(ctx, taskID)
	})
}

// RunWithFields is the field-aware variant. The handler receives every
// field on the stream entry, not just task_id, so callers (e.g. the
// callback worker) can read auxiliary metadata like attempt counts.
func (c *Consumer) RunWithFields(ctx context.Context, consumerName string, handler func(ctx context.Context, fields map[string]any) error) error {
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
				_ = handler(ctx, msg.Values)
				_ = c.rdb.XAck(ctx, c.stream, c.group, msg.ID).Err()
			}
		}
	}
}
