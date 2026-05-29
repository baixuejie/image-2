package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/redis/go-redis/v9"
)

type recoveryRepo interface {
	IncrementRetry(ctx context.Context, id task.TaskID) (int, error)
	UpdateFailed(ctx context.Context, id task.TaskID, body []byte, finishedAt time.Time) error
	ListPendingOrRunningSince(ctx context.Context, since time.Time) ([]task.TaskID, error)
}

type redisAcker interface {
	XAck(ctx context.Context, stream, group string, ids ...string) *redis.IntCmd
}

type publisher interface {
	Publish(ctx context.Context, taskID string) (string, error)
}

type claimer interface {
	ClaimOnce(ctx context.Context, count int64) (msgIDs, taskIDs []string, err error)
}

// ReaperHandler returns a handler suitable for queue.Reaper.Run that:
//   - bumps retry_count on each reclaimed PEL entry,
//   - if retry_count > maxRetries, marks the task FAILED and XACKs (drops),
//   - otherwise republishes via prod and XACKs.
//
// IncrementRetry returning ErrTaskNotFound means the task row is gone, so the
// PEL entry is XACKed and dropped. Any other error is returned without XACK so
// the entry stays in the PEL for the next tick.
func ReaperHandler(tasks recoveryRepo, rdb redisAcker, prod publisher, stream, group string, maxRetries int) func(ctx context.Context, msgID, taskID string) error {
	return func(ctx context.Context, msgID, taskID string) error {
		if taskID == "" {
			_ = rdb.XAck(ctx, stream, group, msgID).Err()
			return nil
		}
		newCount, err := tasks.IncrementRetry(ctx, task.TaskID(taskID))
		if err != nil {
			if errors.Is(err, mysqlrepo.ErrTaskNotFound) {
				_ = rdb.XAck(ctx, stream, group, msgID).Err()
				return nil
			}
			return fmt.Errorf("increment retry: %w", err)
		}
		if newCount > maxRetries {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type":    "server_error",
					"code":    "retry_budget_exceeded",
					"message": fmt.Sprintf("retry budget exceeded after %d attempts", newCount),
				},
			})
			_ = tasks.UpdateFailed(ctx, task.TaskID(taskID), body, time.Now())
			_ = rdb.XAck(ctx, stream, group, msgID).Err()
			return nil
		}
		if _, err := prod.Publish(ctx, taskID); err != nil {
			return fmt.Errorf("republish: %w", err)
		}
		_ = rdb.XAck(ctx, stream, group, msgID).Err()
		return nil
	}
}

// BootRecover runs once at process start. It drains the PEL via repeated
// XAUTOCLAIM (min-idle = 0) calling handler for each entry, then reconciles
// MySQL pending/running tasks created since `since` by re-publishing them
// to the stream. The 100-iteration cap is a safety net; in practice
// XAUTOCLAIM 0 0 returns everything within a few calls.
func BootRecover(ctx context.Context, rdb redisAcker, tasks recoveryRepo, prod publisher, claim claimer, stream, group string, since time.Time, handler func(ctx context.Context, msgID, taskID string) error) error {
	for i := 0; i < 100; i++ {
		msgIDs, taskIDs, err := claim.ClaimOnce(ctx, 100)
		if err != nil {
			return fmt.Errorf("claim once: %w", err)
		}
		if len(msgIDs) == 0 {
			break
		}
		for j := range msgIDs {
			if err := handler(ctx, msgIDs[j], taskIDs[j]); err != nil {
				return fmt.Errorf("recover handler: %w", err)
			}
		}
	}
	ids, err := tasks.ListPendingOrRunningSince(ctx, since)
	if err != nil {
		return fmt.Errorf("list pending: %w", err)
	}
	for _, id := range ids {
		if _, err := prod.Publish(ctx, string(id)); err != nil {
			return fmt.Errorf("reconcile publish %s: %w", id, err)
		}
	}
	return nil
}
