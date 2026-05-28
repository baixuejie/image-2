package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limiter struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Limiter { return &Limiter{rdb: rdb} }

func (l *Limiter) Allow(ctx context.Context, apiKeyID int64, rpm, rps int) (bool, string, error) {
	if rps > 0 {
		ok, err := l.bump(ctx, fmt.Sprintf("image:ratelimit:%d:rps", apiKeyID), 2*time.Second, rps)
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, "rps", nil
		}
	}
	if rpm > 0 {
		ok, err := l.bump(ctx, fmt.Sprintf("image:ratelimit:%d:rpm", apiKeyID), 70*time.Second, rpm)
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, "rpm", nil
		}
	}
	return true, "", nil
}

func (l *Limiter) bump(ctx context.Context, key string, ttl time.Duration, max int) (bool, error) {
	pipe := l.rdb.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return false, err
	}
	return incr.Val() <= int64(max), nil
}
