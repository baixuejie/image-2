package queue

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

type Reaper struct {
	rdb     *redis.Client
	stream  string
	group   string
	claimer string
	minIdle time.Duration
}

func NewReaper(rdb *redis.Client, stream, group, claimer string, minIdle time.Duration) *Reaper {
	return &Reaper{rdb: rdb, stream: stream, group: group, claimer: claimer, minIdle: minIdle}
}

// ClaimOnce performs a single XAUTOCLAIM call and returns parallel slices of
// message IDs and decoded task_id values.
func (r *Reaper) ClaimOnce(ctx context.Context, count int64) ([]string, []string, error) {
	msgs, _, err := r.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   r.stream,
		Group:    r.group,
		Consumer: r.claimer,
		MinIdle:  r.minIdle,
		Start:    "0-0",
		Count:    count,
	}).Result()
	if err != nil {
		return nil, nil, err
	}
	msgIDs := make([]string, 0, len(msgs))
	taskIDs := make([]string, 0, len(msgs))
	for _, m := range msgs {
		tid, _ := m.Values["task_id"].(string)
		msgIDs = append(msgIDs, m.ID)
		taskIDs = append(taskIDs, tid)
	}
	return msgIDs, taskIDs, nil
}

// Run loops on `interval`, calling handler(msgID, taskID) for every reclaimed
// PEL entry. The handler is responsible for XACK'ing on success; entries left
// unacked stay in the PEL and will be picked up on the next tick.
func (r *Reaper) Run(ctx context.Context, interval time.Duration, handler func(ctx context.Context, msgID, taskID string) error) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			msgIDs, taskIDs, err := r.ClaimOnce(ctx, 100)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return nil
				}
				continue
			}
			for i := range msgIDs {
				_ = handler(ctx, msgIDs[i], taskIDs[i])
			}
		}
	}
}
