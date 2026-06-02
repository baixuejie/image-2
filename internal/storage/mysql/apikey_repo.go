package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrAPIKeyNotFound = errors.New("api key not found")

type APIKey struct {
	ID           int64
	KeyHash      string
	UpstreamKey  string
	Username     string
	Email        string
	DisplayName  string
	Organization string
	Phone        string
	Remark       string
	Name         string
	RateLimitRPM int
	RateLimitRPS int
	Enabled      bool
	CreatedAt    time.Time
	UpdatedAt    *time.Time
}

type CreateAPIKeyParams struct {
	KeyHash      string
	UpstreamKey  string
	Username     string
	Email        string
	DisplayName  string
	Organization string
	Phone        string
	Remark       string
	Name         string
	RateLimitRPM int
	RateLimitRPS int
	Enabled      bool
}

type UpdateAPIKeyParams struct {
	Username     string
	Email        string
	DisplayName  string
	Organization string
	Phone        string
	Remark       string
	Name         string
	RateLimitRPM int
	RateLimitRPS int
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

	const q = `SELECT id, key_hash, IFNULL(upstream_api_key, ''), IFNULL(username, ''), IFNULL(email, ''),
	                  IFNULL(display_name, ''), IFNULL(organization, ''), IFNULL(phone, ''), IFNULL(remark, ''),
	                  name, rate_limit_rpm, rate_limit_rps, enabled, created_at, updated_at
	           FROM api_keys WHERE key_hash = ? LIMIT 1`
	var k APIKey
	var enabled int
	var updatedAt sql.NullTime
	err := r.db.QueryRowContext(ctx, q, hash).Scan(
		&k.ID, &k.KeyHash, &k.UpstreamKey, &k.Username, &k.Email, &k.DisplayName, &k.Organization, &k.Phone, &k.Remark,
		&k.Name, &k.RateLimitRPM, &k.RateLimitRPS, &enabled, &k.CreatedAt, &updatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return APIKey{}, ErrAPIKeyNotFound
	}
	if err != nil {
		return APIKey{}, err
	}
	k.Enabled = enabled != 0
	k.UpdatedAt = nullTimePtr(updatedAt)

	if r.ttl > 0 {
		r.mu.Lock()
		r.cache[hash] = apiKeyCacheEntry{key: k, expiresAt: time.Now().Add(r.ttl)}
		r.mu.Unlock()
	}
	return k, nil
}

func (r *APIKeyRepo) ListAPIKeys(ctx context.Context) ([]APIKey, error) {
	const q = `SELECT id, key_hash, IFNULL(upstream_api_key, ''), IFNULL(username, ''), IFNULL(email, ''),
	                  IFNULL(display_name, ''), IFNULL(organization, ''), IFNULL(phone, ''), IFNULL(remark, ''),
	                  name, rate_limit_rpm, rate_limit_rps, enabled, created_at, updated_at
	           FROM api_keys ORDER BY created_at DESC, id DESC`
	rows, err := r.db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]APIKey, 0)
	for rows.Next() {
		var k APIKey
		var enabled int
		var updatedAt sql.NullTime
		if err := rows.Scan(
			&k.ID, &k.KeyHash, &k.UpstreamKey, &k.Username, &k.Email, &k.DisplayName, &k.Organization, &k.Phone, &k.Remark,
			&k.Name, &k.RateLimitRPM, &k.RateLimitRPS, &enabled, &k.CreatedAt, &updatedAt,
		); err != nil {
			return nil, err
		}
		k.Enabled = enabled != 0
		k.UpdatedAt = nullTimePtr(updatedAt)
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *APIKeyRepo) CreateAPIKey(ctx context.Context, p CreateAPIKeyParams) (APIKey, error) {
	enabled := 0
	if p.Enabled {
		enabled = 1
	}
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx, `INSERT INTO api_keys
		(key_hash, upstream_api_key, username, email, display_name, organization, phone, remark, name, rate_limit_rpm, rate_limit_rps, enabled, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		p.KeyHash, p.UpstreamKey, p.Username, p.Email, p.DisplayName, p.Organization, p.Phone, p.Remark, p.Name, p.RateLimitRPM, p.RateLimitRPS, enabled, now, now,
	)
	if err != nil {
		return APIKey{}, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return APIKey{}, fmt.Errorf("last insert id: %w", err)
	}
	r.clearCache()
	return APIKey{
		ID:           id,
		KeyHash:      p.KeyHash,
		UpstreamKey:  p.UpstreamKey,
		Username:     p.Username,
		Email:        p.Email,
		DisplayName:  p.DisplayName,
		Organization: p.Organization,
		Phone:        p.Phone,
		Remark:       p.Remark,
		Name:         p.Name,
		RateLimitRPM: p.RateLimitRPM,
		RateLimitRPS: p.RateLimitRPS,
		Enabled:      p.Enabled,
		CreatedAt:    now,
		UpdatedAt:    &now,
	}, nil
}

func (r *APIKeyRepo) UpdateAPIKey(ctx context.Context, id int64, p UpdateAPIKeyParams) (APIKey, error) {
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx, `UPDATE api_keys
		SET username = ?, email = ?, display_name = ?, organization = ?, phone = ?, remark = ?,
		    name = ?, rate_limit_rpm = ?, rate_limit_rps = ?, updated_at = ?
		WHERE id = ?`,
		p.Username, p.Email, p.DisplayName, p.Organization, p.Phone, p.Remark,
		p.Name, p.RateLimitRPM, p.RateLimitRPS, now, id,
	)
	if err != nil {
		return APIKey{}, err
	}
	if rows, err := res.RowsAffected(); err != nil {
		return APIKey{}, err
	} else if rows == 0 {
		return APIKey{}, ErrAPIKeyNotFound
	}
	r.clearCache()
	return r.getByID(ctx, id)
}

func (r *APIKeyRepo) SetAPIKeyEnabled(ctx context.Context, id int64, enabled bool) (APIKey, error) {
	enabledInt := 0
	if enabled {
		enabledInt = 1
	}
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx, `UPDATE api_keys SET enabled = ?, updated_at = ? WHERE id = ?`, enabledInt, now, id)
	if err != nil {
		return APIKey{}, err
	}
	if rows, err := res.RowsAffected(); err != nil {
		return APIKey{}, err
	} else if rows == 0 {
		return APIKey{}, ErrAPIKeyNotFound
	}
	r.clearCache()
	return r.getByID(ctx, id)
}

func (r *APIKeyRepo) getByID(ctx context.Context, id int64) (APIKey, error) {
	const q = `SELECT id, key_hash, IFNULL(upstream_api_key, ''), IFNULL(username, ''), IFNULL(email, ''),
	                  IFNULL(display_name, ''), IFNULL(organization, ''), IFNULL(phone, ''), IFNULL(remark, ''),
	                  name, rate_limit_rpm, rate_limit_rps, enabled, created_at, updated_at
	           FROM api_keys WHERE id = ? LIMIT 1`
	var k APIKey
	var enabled int
	var updatedAt sql.NullTime
	err := r.db.QueryRowContext(ctx, q, id).Scan(
		&k.ID, &k.KeyHash, &k.UpstreamKey, &k.Username, &k.Email, &k.DisplayName, &k.Organization, &k.Phone, &k.Remark,
		&k.Name, &k.RateLimitRPM, &k.RateLimitRPS, &enabled, &k.CreatedAt, &updatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return APIKey{}, ErrAPIKeyNotFound
	}
	if err != nil {
		return APIKey{}, err
	}
	k.Enabled = enabled != 0
	k.UpdatedAt = nullTimePtr(updatedAt)
	return k, nil
}

func (r *APIKeyRepo) GetByID(ctx context.Context, id int64) (APIKey, error) {
	return r.getByID(ctx, id)
}

func (r *APIKeyRepo) FirstEnabled(ctx context.Context) (task.UpstreamKey, error) {
	const q = `SELECT id, key_hash, IFNULL(upstream_api_key, ''), IFNULL(username, ''), IFNULL(email, ''),
	                  IFNULL(display_name, ''), IFNULL(organization, ''), IFNULL(phone, ''), IFNULL(remark, ''),
	                  name, rate_limit_rpm, rate_limit_rps, enabled, created_at, updated_at
	           FROM api_keys WHERE enabled = 1 AND upstream_api_key IS NOT NULL AND upstream_api_key <> '' ORDER BY created_at ASC, id ASC LIMIT 1`
	var k APIKey
	var enabled int
	var updatedAt sql.NullTime
	err := r.db.QueryRowContext(ctx, q).Scan(
		&k.ID, &k.KeyHash, &k.UpstreamKey, &k.Username, &k.Email, &k.DisplayName, &k.Organization, &k.Phone, &k.Remark,
		&k.Name, &k.RateLimitRPM, &k.RateLimitRPS, &enabled, &k.CreatedAt, &updatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return task.UpstreamKey{}, ErrAPIKeyNotFound
	}
	if err != nil {
		return task.UpstreamKey{}, err
	}
	k.Enabled = enabled != 0
	k.UpdatedAt = nullTimePtr(updatedAt)
	return task.UpstreamKey{ID: k.ID, Key: k.UpstreamKey}, nil
}

func nullTimePtr(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	return &t.Time
}

func (r *APIKeyRepo) clearCache() {
	if r.ttl <= 0 {
		return
	}
	r.mu.Lock()
	r.cache = make(map[string]apiKeyCacheEntry)
	r.mu.Unlock()
}
