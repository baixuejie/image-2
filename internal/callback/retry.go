package callback

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RetryKey is the Redis ZSET that holds delayed callback retries. Score
// is the ready-at unix-millis epoch; member encodes "<taskID>#<attempt>"
// where attempt is the next attempt number (1-based).
const RetryKey = "image:callback:retry"

// RetryQueue persists delayed callback retries in a Redis ZSET. Entries
// become eligible when their score (ready-at, ms) <= now. The dispatcher
// loop drains eligible entries and republishes them onto the live
// callback stream.
type RetryQueue struct {
	rdb *redis.Client
	key string
}

// NewRetryQueue returns a RetryQueue backed by the provided client. The
// default key is image:callback:retry; callers can override via NewRetryQueueWithKey
// (used by tests that need parallel-safe keys).
func NewRetryQueue(rdb *redis.Client) *RetryQueue {
	return &RetryQueue{rdb: rdb, key: RetryKey}
}

// NewRetryQueueWithKey is the test-only constructor for an alternate ZSET key.
func NewRetryQueueWithKey(rdb *redis.Client, key string) *RetryQueue {
	return &RetryQueue{rdb: rdb, key: key}
}

// Schedule inserts taskID with the given attempt number, ready at readyAt.
// Score is unix-millis so subsecond precision survives ZRANGEBYSCORE.
func (q *RetryQueue) Schedule(ctx context.Context, taskID string, attempt int, readyAt time.Time) error {
	if taskID == "" {
		return fmt.Errorf("callback retry: empty task id")
	}
	member := taskID + "#" + strconv.Itoa(attempt)
	return q.rdb.ZAdd(ctx, q.key, redis.Z{
		Score:  float64(readyAt.UnixMilli()),
		Member: member,
	}).Err()
}

// retryEntry decodes a ZSET member.
type retryEntry struct {
	TaskID  string
	Attempt int
}

func parseEntry(member string) (retryEntry, error) {
	hash := strings.LastIndexByte(member, '#')
	if hash < 0 {
		return retryEntry{}, fmt.Errorf("callback retry: malformed member %q", member)
	}
	att, err := strconv.Atoi(member[hash+1:])
	if err != nil {
		return retryEntry{}, fmt.Errorf("callback retry: bad attempt in %q: %w", member, err)
	}
	return retryEntry{TaskID: member[:hash], Attempt: att}, nil
}

// publisher matches the field-aware producer used to re-enqueue retries
// onto the live callback stream.
type fieldPublisher interface {
	PublishWith(ctx context.Context, fields map[string]any) (string, error)
}

// Dispatcher pumps due entries from the retry ZSET back onto the callback
// stream. It uses a ZRANGEBYSCORE/ZREM loop with a small batch so multiple
// dispatchers (in HA setups) can race safely — ZREM returning 0 means
// another instance grabbed it first; just skip.
type Dispatcher struct {
	Queue   *RetryQueue
	Pub     fieldPublisher
	Tick    time.Duration
	Batch   int64
	NowFunc func() time.Time
}

// NewDispatcher returns a Dispatcher with sane defaults: 1s tick, 100-entry
// batches. tick must be >0 in production; tests can override directly.
func NewDispatcher(q *RetryQueue, pub fieldPublisher) *Dispatcher {
	return &Dispatcher{
		Queue:   q,
		Pub:     pub,
		Tick:    time.Second,
		Batch:   100,
		NowFunc: time.Now,
	}
}

// Run loops until ctx is cancelled, draining due entries on each tick.
// Errors are non-fatal — Redis hiccups recover on the next tick — but
// would be useful to log when wired up. Returns nil on graceful exit.
func (d *Dispatcher) Run(ctx context.Context) error {
	if d.Tick <= 0 {
		d.Tick = time.Second
	}
	if d.Batch <= 0 {
		d.Batch = 100
	}
	if d.NowFunc == nil {
		d.NowFunc = time.Now
	}
	tick := time.NewTicker(d.Tick)
	defer tick.Stop()
	for {
		_, _ = d.DrainOnce(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// DrainOnce moves every due entry (score <= now) from the retry ZSET onto
// the live stream. Returns the count moved. Used by tests for deterministic
// inspection without spinning Run.
func (d *Dispatcher) DrainOnce(ctx context.Context) (int, error) {
	now := d.NowFunc().UnixMilli()
	members, err := d.Queue.rdb.ZRangeByScore(ctx, d.Queue.key, &redis.ZRangeBy{
		Min:    "-inf",
		Max:    strconv.FormatInt(now, 10),
		Offset: 0,
		Count:  d.Batch,
	}).Result()
	if err != nil {
		return 0, fmt.Errorf("zrangebyscore: %w", err)
	}
	moved := 0
	for _, m := range members {
		// ZREM acts as the lock: only the winner moves the member onward.
		removed, err := d.Queue.rdb.ZRem(ctx, d.Queue.key, m).Result()
		if err != nil {
			return moved, fmt.Errorf("zrem %q: %w", m, err)
		}
		if removed == 0 {
			continue
		}
		entry, err := parseEntry(m)
		if err != nil {
			// Drop malformed entries; they'd never dispatch correctly.
			continue
		}
		if _, err := d.Pub.PublishWith(ctx, map[string]any{
			"task_id": entry.TaskID,
			"attempt": strconv.Itoa(entry.Attempt),
		}); err != nil {
			// On publish failure, put it back so we retry next tick.
			_ = d.Queue.rdb.ZAdd(ctx, d.Queue.key, redis.Z{
				Score:  float64(now),
				Member: m,
			}).Err()
			return moved, fmt.Errorf("republish %q: %w", entry.TaskID, err)
		}
		moved++
	}
	return moved, nil
}
