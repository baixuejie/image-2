package runtime

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

const (
	KeyUpstreamBaseURL          = "upstream.base_url"
	KeyUpstreamConcurrencyLimit = "upstream.concurrency_limit"
	KeyImageRetentionDays       = "image.retention_days"
)

type Store interface {
	GetAll(ctx context.Context) (map[string]string, error)
	SetMany(ctx context.Context, values map[string]string) error
}

type Defaults struct {
	UpstreamBaseURL          string
	UpstreamConcurrencyLimit int
	ImageRetentionDays       int
}

type Snapshot struct {
	UpstreamBaseURL          string `json:"upstream_base_url"`
	UpstreamConcurrencyLimit int    `json:"upstream_concurrency_limit"`
	ImageRetentionDays       int    `json:"image_retention_days"`
}

type Update struct {
	UpstreamBaseURL          string `json:"upstream_base_url"`
	UpstreamConcurrencyLimit int    `json:"upstream_concurrency_limit"`
	ImageRetentionDays       int    `json:"image_retention_days"`
}

type SettingsManager struct {
	defaults Defaults
	store    Store
}

func NewSettingsManager(defaults Defaults, store Store) *SettingsManager {
	if defaults.UpstreamConcurrencyLimit <= 0 {
		defaults.UpstreamConcurrencyLimit = 1
	}
	if defaults.ImageRetentionDays <= 0 {
		defaults.ImageRetentionDays = 3
	}
	return &SettingsManager{defaults: defaults, store: store}
}

func (m *SettingsManager) Snapshot(ctx context.Context) (Snapshot, error) {
	values, err := m.store.GetAll(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	return m.snapshotFrom(values), nil
}

func (m *SettingsManager) Update(ctx context.Context, update Update) error {
	if err := validateUpdate(update); err != nil {
		return err
	}
	return m.store.SetMany(ctx, map[string]string{
		KeyUpstreamBaseURL:          strings.TrimSpace(update.UpstreamBaseURL),
		KeyUpstreamConcurrencyLimit: strconv.Itoa(update.UpstreamConcurrencyLimit),
		KeyImageRetentionDays:       strconv.Itoa(update.ImageRetentionDays),
	})
}

func (m *SettingsManager) UpstreamBaseURL(ctx context.Context) (string, error) {
	snap, err := m.Snapshot(ctx)
	return snap.UpstreamBaseURL, err
}

func (m *SettingsManager) UpstreamConcurrencyLimit(ctx context.Context) (int, error) {
	snap, err := m.Snapshot(ctx)
	return snap.UpstreamConcurrencyLimit, err
}

func (m *SettingsManager) ImageRetentionDays(ctx context.Context) (int, error) {
	snap, err := m.Snapshot(ctx)
	return snap.ImageRetentionDays, err
}

func (m *SettingsManager) snapshotFrom(values map[string]string) Snapshot {
	out := Snapshot{
		UpstreamBaseURL:          m.defaults.UpstreamBaseURL,
		UpstreamConcurrencyLimit: m.defaults.UpstreamConcurrencyLimit,
		ImageRetentionDays:       m.defaults.ImageRetentionDays,
	}
	if v := strings.TrimSpace(values[KeyUpstreamBaseURL]); v != "" {
		out.UpstreamBaseURL = v
	}
	if raw := strings.TrimSpace(values[KeyUpstreamConcurrencyLimit]); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			out.UpstreamConcurrencyLimit = n
		}
	}
	if raw := strings.TrimSpace(values[KeyImageRetentionDays]); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			out.ImageRetentionDays = n
		}
	}
	return out
}

func validateUpdate(update Update) error {
	if strings.TrimSpace(update.UpstreamBaseURL) == "" {
		return errors.New("upstream_base_url is required")
	}
	if _, err := url.ParseRequestURI(strings.TrimSpace(update.UpstreamBaseURL)); err != nil {
		return err
	}
	if update.UpstreamConcurrencyLimit <= 0 {
		return errors.New("upstream_concurrency_limit must be positive")
	}
	if update.ImageRetentionDays <= 0 {
		return errors.New("image_retention_days must be positive")
	}
	return nil
}

type MemoryStore struct {
	mu     sync.RWMutex
	values map[string]string
}

func NewMemoryStore(values map[string]string) *MemoryStore {
	cp := make(map[string]string, len(values))
	for k, v := range values {
		cp[k] = v
	}
	return &MemoryStore{values: cp}
}

func (s *MemoryStore) GetAll(context.Context) (map[string]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := make(map[string]string, len(s.values))
	for k, v := range s.values {
		cp[k] = v
	}
	return cp, nil
}

func (s *MemoryStore) SetMany(_ context.Context, values map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range values {
		s.values[k] = v
	}
	return nil
}
