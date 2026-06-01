package migratecmd

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRunCallsMigratorWithConfiguredDSNAndMigrationsDir(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	writeConfig(t, cfgPath, "file-dsn")

	var gotDSN string
	var gotDir string
	err := Run(
		[]string{"-config", cfgPath, "-migrations-dir", "/app/migrations"},
		func(dsn, migrationsDir string) error {
			gotDSN = dsn
			gotDir = migrationsDir
			return nil
		},
		&bytes.Buffer{},
		&bytes.Buffer{},
	)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if gotDSN != "file-dsn" {
		t.Fatalf("dsn = %q, want file-dsn", gotDSN)
	}
	if gotDir != "/app/migrations" {
		t.Fatalf("migrations dir = %q, want /app/migrations", gotDir)
	}
}

func TestRunUsesConfigEnvOverride(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	writeConfig(t, cfgPath, "file-dsn")
	t.Setenv("IMAGE2_MYSQL_DSN", "env-dsn")

	var gotDSN string
	err := Run(
		[]string{"-config", cfgPath},
		func(dsn, migrationsDir string) error {
			gotDSN = dsn
			return nil
		},
		&bytes.Buffer{},
		&bytes.Buffer{},
	)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if gotDSN != "env-dsn" {
		t.Fatalf("dsn = %q, want env-dsn", gotDSN)
	}
}

func TestRunReturnsMigratorError(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	writeConfig(t, cfgPath, "file-dsn")
	wantErr := errors.New("migrate failed")

	err := Run(
		[]string{"-config", cfgPath},
		func(dsn, migrationsDir string) error {
			return wantErr
		},
		&bytes.Buffer{},
		&bytes.Buffer{},
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run error = %v, want %v", err, wantErr)
	}
}

func writeConfig(t *testing.T, path, dsn string) {
	t.Helper()
	body := []byte(`
server:
  addr: ":8080"
  read_timeout: 30s
  write_timeout: 30s
mysql:
  dsn: "` + dsn + `"
  max_open_conns: 1
  max_idle_conns: 1
redis:
  addr: "redis:6379"
  db: 0
  password: ""
worker:
  pool_size: 1
  upstream_timeout: 1m
  retry_max: 1
storage:
  local:
    base_dir: "/app/data/images"
    file_url_prefix: "http://127.0.0.1:8080/v1/files"
upstream:
  base_url: "http://upstream"
reaper:
  pending_timeout: 1s
  pel_timeout: 1m
callback:
  pool_size: 1
secret:
  key: ""
log:
  level: "info"
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
}
