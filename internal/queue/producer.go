package queue

import (
	"context"

	"github.com/redis/go-redis/v9"
)

type Producer struct {
	rdb    *redis.Client
	stream string
}

func NewProducer(rdb *redis.Client, stream string) *Producer {
	return &Producer{rdb: rdb, stream: stream}
}

func (p *Producer) Publish(ctx context.Context, taskID string) (string, error) {
	return p.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: p.stream,
		Values: map[string]any{"task_id": taskID},
	}).Result()
}

// PublishWith adds an entry with arbitrary fields. Used by the callback
// retry dispatcher to thread the attempt counter alongside task_id.
func (p *Producer) PublishWith(ctx context.Context, fields map[string]any) (string, error) {
	return p.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: p.stream,
		Values: fields,
	}).Result()
}
