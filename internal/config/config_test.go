package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoad_FromYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	body := []byte(`
server:
  addr: ":9090"
  read_timeout: 5s
  write_timeout: 5s
mysql:
  dsn: "u:p@tcp(127.0.0.1:3306)/db"
  max_open_conns: 10
  max_idle_conns: 2
redis:
  addr: "127.0.0.1:6379"
  db: 0
worker:
  pool_size: 4
  upstream_timeout: 1m
  retry_max: 1
storage:
  local:
    base_dir: "/tmp/x"
    file_url_prefix: "http://h/v1/files"
    retention_days: 5
upstream:
  base_url: "http://up"
reaper:
  pending_timeout: 30s
  pel_timeout: 5m
callback:
  pool_size: 6
log:
  level: "debug"
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Server.Addr != ":9090" {
		t.Errorf("Server.Addr = %q", cfg.Server.Addr)
	}
	if cfg.Server.ReadTimeout != 5*time.Second {
		t.Errorf("Server.ReadTimeout = %v", cfg.Server.ReadTimeout)
	}
	if cfg.Worker.PoolSize != 4 {
		t.Errorf("Worker.PoolSize = %d", cfg.Worker.PoolSize)
	}
	if cfg.Storage.Local.BaseDir != "/tmp/x" {
		t.Errorf("Storage.Local.BaseDir = %q", cfg.Storage.Local.BaseDir)
	}
	if cfg.Storage.Local.RetentionDays != 5 {
		t.Errorf("Storage.Local.RetentionDays = %d", cfg.Storage.Local.RetentionDays)
	}
	if cfg.Callback.PoolSize != 6 {
		t.Errorf("Callback.PoolSize = %d, want 6", cfg.Callback.PoolSize)
	}
}

func TestLoad_EnvOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	body := []byte(`
server:
  addr: ":8080"
  read_timeout: 30s
  write_timeout: 30s
mysql:
  dsn: "x"
  max_open_conns: 1
  max_idle_conns: 1
redis:
  addr: "127.0.0.1:6379"
  db: 0
worker:
  pool_size: 1
  upstream_timeout: 1m
  retry_max: 0
storage:
  local:
    base_dir: "/tmp"
    file_url_prefix: "http://h"
upstream:
  base_url: "http://up"
  concurrency_limit: 16
reaper:
  pending_timeout: 1s
  pel_timeout: 1m
callback:
  pool_size: 0
log:
  level: "info"
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("IMAGE2_UPSTREAM_CONCURRENCY_LIMIT", "24")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Upstream.ConcurrencyLimit != 24 {
		t.Errorf("Upstream.ConcurrencyLimit = %d, want override from env", cfg.Upstream.ConcurrencyLimit)
	}
}
