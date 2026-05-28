package mysql

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
)

var ErrAPIKeyNotFound = errors.New("api key not found")

type APIKey struct {
	ID           int64
	KeyHash      string
	Name         string
	RateLimitRPM int
	RateLimitRPS int
	Enabled      bool
	CreatedAt    time.Time
}

type APIKeyRepo struct {
	db    *sql.DB
	ttl   time.Duration
	mu    sync.RWMutex
	cache map[string]apiKeyCacheEntry
}

type apiKeyCacheEntry struct {
	key       APIKey
	expiresAt time.Time
}

func NewAPIKeyRepo(db *sql.DB, cacheTTL time.Duration) *APIKeyRepo {
	return &APIKeyRepo{db: db, ttl: cacheTTL, cache: make(map[string]apiKeyCacheEntry)}
}

func (r *APIKeyRepo) FindByHash(ctx context.Context, hash string) (APIKey, error) {
	if r.ttl > 0 {
		r.mu.RLock()
		ent, ok := r.cache[hash]
		r.mu.RUnlock()
		if ok && time.Now().Before(ent.expiresAt) {
			return ent.key, nil
		}
	}

	const q = `SELECT id, key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at
	           FROM api_keys WHERE key_hash = ? LIMIT 1`
	var k APIKey
	var enabled int
	err := r.db.QueryRowContext(ctx, q, hash).Scan(
		&k.ID, &k.KeyHash, &k.Name, &k.RateLimitRPM, &k.RateLimitRPS, &enabled, &k.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return APIKey{}, ErrAPIKeyNotFound
	}
	if err != nil {
		return APIKey{}, err
	}
	k.Enabled = enabled != 0

	if r.ttl > 0 {
		r.mu.Lock()
		r.cache[hash] = apiKeyCacheEntry{key: k, expiresAt: time.Now().Add(r.ttl)}
		r.mu.Unlock()
	}
	return k, nil
}
