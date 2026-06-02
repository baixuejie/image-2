package mysql

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"testing"
	"time"
)

func TestAPIKeyRepo_FindByHash(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IMAGE2_TEST_MYSQL_DSN not set")
	}
	if err := MigrateUp(dsn, "../../../migrations"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	plain := "sk-test-" + time.Now().Format("150405.000000")
	sum := sha256.Sum256([]byte(plain))
	hash := hex.EncodeToString(sum[:])

	if _, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES (?, 'test', 60, 5, 1, NOW())`, hash); err != nil {
		t.Fatalf("seed: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM api_keys WHERE key_hash = ?`, hash) })

	repo := NewAPIKeyRepo(db, 0) // 0 → no cache
	got, err := repo.FindByHash(context.Background(), hash)
	if err != nil {
		t.Fatalf("find: %v", err)
	}
	if got.KeyHash != hash || got.Name != "test" || !got.Enabled {
		t.Errorf("unexpected: %+v", got)
	}

	if _, err := repo.FindByHash(context.Background(), "missing"); err != ErrAPIKeyNotFound {
		t.Errorf("err = %v want ErrAPIKeyNotFound", err)
	}
}

func TestAPIKeyRepo_FirstEnabledRequiresStoredUpstreamKey(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IMAGE2_TEST_MYSQL_DSN not set")
	}
	if err := MigrateUp(dsn, "../../../migrations"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	prefix := "first-enabled-" + time.Now().Format("150405.000000")
	missingHash := prefix + "-missing"
	withHash := prefix + "-with"
	if _, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES (?, 'missing-upstream', 60, 5, 1, NOW())`, missingHash); err != nil {
		t.Fatalf("seed missing upstream: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM api_keys WHERE key_hash IN (?, ?)`, missingHash, withHash) })

	repo := NewAPIKeyRepo(db, 0)
	if _, err := repo.FirstEnabled(context.Background()); !errors.Is(err, ErrAPIKeyNotFound) {
		t.Fatalf("FirstEnabled with only missing upstream key err = %v, want ErrAPIKeyNotFound", err)
	}

	created, err := repo.CreateAPIKey(context.Background(), CreateAPIKeyParams{
		KeyHash:      withHash,
		UpstreamKey:  "sk-real-upstream",
		Name:         "with-upstream",
		RateLimitRPM: 60,
		RateLimitRPS: 5,
		Enabled:      true,
	})
	if err != nil {
		t.Fatalf("create with upstream: %v", err)
	}
	got, err := repo.FirstEnabled(context.Background())
	if err != nil {
		t.Fatalf("FirstEnabled: %v", err)
	}
	if got.ID != created.ID || got.Key != "sk-real-upstream" {
		t.Fatalf("FirstEnabled = %+v, want id=%d key=sk-real-upstream", got, created.ID)
	}
}

func TestAPIKeyRepo_CreateAndUpdateProfileFields(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IMAGE2_TEST_MYSQL_DSN not set")
	}
	if err := MigrateUp(dsn, "../../../migrations"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	hash := "profile-" + time.Now().Format("150405.000000")
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM api_keys WHERE key_hash = ?`, hash) })
	repo := NewAPIKeyRepo(db, 0)
	created, err := repo.CreateAPIKey(context.Background(), CreateAPIKeyParams{
		KeyHash:      hash,
		UpstreamKey:  "sk-profile",
		Username:     "alice",
		Email:        "alice@example.com",
		DisplayName:  "Alice Chen",
		Organization: "Example Inc",
		Phone:        "+86-13800000000",
		Remark:       "primary production key",
		Name:         "Alice",
		RateLimitRPM: 600,
		RateLimitRPS: 5,
		Enabled:      true,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.Username != "alice" || created.Email != "alice@example.com" || created.DisplayName != "Alice Chen" ||
		created.Organization != "Example Inc" || created.Phone != "+86-13800000000" || created.Remark != "primary production key" {
		t.Fatalf("created profile fields lost: %+v", created)
	}
	updated, err := repo.UpdateAPIKey(context.Background(), created.ID, UpdateAPIKeyParams{
		Username:     "bob",
		Email:        "bob@example.com",
		DisplayName:  "Bob Li",
		Organization: "Ops",
		Phone:        "010-12345678",
		Remark:       "backup key",
		Name:         "Bob",
		RateLimitRPM: 1200,
		RateLimitRPS: 10,
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Username != "bob" || updated.Email != "bob@example.com" || updated.DisplayName != "Bob Li" ||
		updated.Organization != "Ops" || updated.Phone != "010-12345678" || updated.Remark != "backup key" {
		t.Fatalf("updated profile fields lost: %+v", updated)
	}
	if updated.UpdatedAt == nil {
		t.Fatal("updated_at should be set")
	}
}

func TestAPIKeyRepo_CacheHit(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IMAGE2_TEST_MYSQL_DSN not set")
	}
	if err := MigrateUp(dsn, "../../../migrations"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	plain := "sk-cache-" + time.Now().Format("150405.000000")
	sum := sha256.Sum256([]byte(plain))
	hash := hex.EncodeToString(sum[:])
	if _, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES (?, 'c', 60, 5, 1, NOW())`, hash); err != nil {
		t.Fatalf("seed: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM api_keys WHERE key_hash = ?`, hash) })

	repo := NewAPIKeyRepo(db, time.Minute)
	if _, err := repo.FindByHash(context.Background(), hash); err != nil {
		t.Fatalf("first: %v", err)
	}
	// Mutate row; cache must still see old name.
	_, _ = db.Exec(`UPDATE api_keys SET name='changed' WHERE key_hash = ?`, hash)
	got, err := repo.FindByHash(context.Background(), hash)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if got.Name != "c" {
		t.Errorf("expected cached 'c', got %q", got.Name)
	}
}
