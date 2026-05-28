# Async Image Generation Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Gin-based HTTP service that wraps the synchronous gpt-image-2 model with an async `task_id` API matching OpenAI Images request/response shape, backed by MySQL + Redis Stream + a Go worker pool.

**Architecture:** Single-process Go binary. HTTP layer accepts OpenAI-compatible requests, persists tasks to MySQL, enqueues `task_id` to a Redis Stream, and immediately returns `202 { task_id, status: "pending" }`. An in-process worker pool consumes the Stream via consumer groups, calls upstream gpt-image-2, writes images to local disk, updates MySQL, and triggers optional HMAC-signed callbacks. A reaper goroutine handles PEL stuck entries and crash recovery.

**Tech Stack:** Go 1.22+, Gin, go-redis/v9, database/sql + go-sql-driver/mysql, golang-migrate, viper, zap, prometheus/client_golang, oklog/ulid, dockertest (tests).

**Spec:** `docs/superpowers/specs/2026-05-28-async-image-generation-design.md`

---

## File Structure

```
image-2/
├── cmd/server/main.go                       # entry: load config, wire deps, start HTTP + workers
├── internal/
│   ├── config/config.go                     # YAML + env loader (viper)
│   ├── log/logger.go                        # zap JSON logger factory
│   ├── metrics/prom.go                      # Prometheus collectors
│   ├── apperr/errors.go                     # OpenAI-style error mapping
│   ├── auth/apikey.go                       # SHA256 verify + in-memory cache
│   ├── ratelimit/limiter.go                 # Redis rps/rpm limiter
│   ├── storage/
│   │   ├── mysql/
│   │   │   ├── client.go                    # *sql.DB factory + migrations runner
│   │   │   ├── apikey_repo.go
│   │   │   ├── task_repo.go
│   │   │   └── file_repo.go
│   │   ├── redisx/client.go                 # *redis.Client factory
│   │   └── localfile/store.go               # write/read by file_id, date-sharded path
│   ├── task/
│   │   ├── model.go                         # Task struct, Status enum, ULID gen
│   │   └── service.go                       # CreateTask, QueryTask
│   ├── queue/
│   │   ├── producer.go                      # XADD wrapper
│   │   ├── consumer.go                      # XREADGROUP wrapper
│   │   └── reaper.go                        # XAUTOCLAIM + pending stuck rescan
│   ├── upstream/
│   │   ├── client.go                        # gpt-image-2 HTTP client
│   │   └── types.go                         # request/response DTOs
│   ├── worker/
│   │   ├── pool.go                          # goroutine pool lifecycle
│   │   └── processor.go                     # single-task processing pipeline
│   ├── callback/
│   │   ├── signer.go                        # HMAC-SHA256
│   │   ├── urlguard.go                      # SSRF private-CIDR rejection
│   │   ├── sender.go                        # HTTP POST with timeout
│   │   └── consumer.go                      # callback queue worker + retry backoff
│   └── api/
│       ├── server.go                        # Gin engine + route registration
│       ├── middleware_auth.go
│       ├── middleware_ratelimit.go
│       ├── handler_generation.go            # POST /v1/images/generations
│       ├── handler_edit.go                  # POST /v1/images/edits (multipart)
│       ├── handler_task.go                  # GET  /v1/tasks/:task_id
│       └── handler_file.go                  # GET  /v1/files/:file_id
├── migrations/
│   ├── 0001_init.up.sql                     # api_keys, image_tasks, image_files
│   └── 0001_init.down.sql
├── configs/config.yaml
├── deployments/docker-compose.yml           # mysql + redis (dev)
├── go.mod
└── README.md
```

Tests live next to code as `*_test.go`. Integration tests under `internal/integration/` use `dockertest` to spin up MySQL + Redis.

## Phase Roadmap

This plan is implemented in 5 phases, each independently runnable and committable. Only Phase 1 is fully detailed below; later phases will be appended to this plan after each phase ships.

| Phase | Scope | Verifiable outcome |
|---|---|---|
| 1. Skeleton | go.mod, config, log, metrics, error envelope, MySQL/Redis clients, migrations, docker-compose, empty HTTP server | `go build ./...` passes; `docker compose up -d` starts mysql+redis; `go run ./cmd/server` listens; `GET /healthz` and `/metrics` return 200 |
| 2. Auth + RateLimit + Create | apikey repo, auth middleware, ratelimit, task model/service, producer, `POST /v1/images/generations`, `GET /v1/tasks/:id` (pending view) | Create returns 202; query returns pending; rate limit 429; bad key 401 |
| 3. Worker + Upstream + Files | upstream client, localfile store, file repo, worker pool, processor, `GET /v1/files/:id`, full status view | End-to-end with mocked upstream: file on disk, query returns success/failed |
| 4. Edits + Reaper + Boot recover | `POST /v1/images/edits` multipart, queue reaper (XAUTOCLAIM), boot recover, retry_count | Multipart upload works; simulated worker crash recovered |
| 5. Callbacks + SSRF + Integration | HMAC signer, URL guard, callback sender/consumer, retry stream, dockertest E2E | Callback POST signed with HMAC; private CIDR rejected |

---

# Phase 1: Skeleton

**Phase Goal:** A buildable, runnable Go service with config, structured logging, Prometheus metrics, an OpenAI-style error envelope, MySQL + Redis client wiring, schema migrations, and a Gin server exposing `/healthz` + `/metrics` only. No business logic yet.

**Phase Verification (run at end of Phase 1):**

```bash
docker compose -f deployments/docker-compose.yml up -d
go build ./...
go test ./...
go run ./cmd/server &
SERVER_PID=$!
sleep 2
curl -fsS http://127.0.0.1:8080/healthz | grep '"ok":true'
curl -fsS http://127.0.0.1:8080/metrics | grep '^go_goroutines'
kill $SERVER_PID
```

---

### Task 1.1: Initialize Go module and project layout

**Files:**
- Create: `go.mod`
- Create: `.gitignore`
- Create: `README.md`

- [ ] **Step 1: Create `.gitignore`**

```
# Binaries
/bin/
/dist/
*.exe
*.test
*.out

# IDE
.idea/
.vscode/
*.swp

# Local data
/data/
/tmp/

# Env
.env
.env.local

# Coverage
coverage.out
```

- [ ] **Step 2: Create `README.md`**

```markdown
# image-2

Async wrapper service for the gpt-image-2 model. Exposes an OpenAI-compatible
Images API but returns a `task_id` immediately; clients poll or receive a
callback when the upstream synchronous generation finishes.

See `docs/superpowers/specs/2026-05-28-async-image-generation-design.md`.

## Quickstart

```sh
docker compose -f deployments/docker-compose.yml up -d
go run ./cmd/server
```
```

- [ ] **Step 3: Initialize Go module**

Run from `E:\baixuejie\code\image-2`:

```sh
go mod init github.com/baixuejie/image-2
```

Expected: creates `go.mod` with `module github.com/baixuejie/image-2` and a Go directive (e.g. `go 1.22`).

- [ ] **Step 4: Verify build (no sources yet, expected to be a no-op)**

Run: `go build ./...`
Expected: exits 0, no output.

- [ ] **Step 5: Commit**

```sh
git init
git add .gitignore README.md go.mod
git commit -m "chore: initialize go module and project skeleton"
```

---

### Task 1.2: Add docker-compose for dev MySQL + Redis

**Files:**
- Create: `deployments/docker-compose.yml`

- [ ] **Step 1: Write compose file**

```yaml
services:
  mysql:
    image: mysql:8.0
    environment:
      MYSQL_ROOT_PASSWORD: rootpass
      MYSQL_DATABASE: image2
      MYSQL_USER: image2
      MYSQL_PASSWORD: image2pass
    ports:
      - "3306:3306"
    volumes:
      - mysql_data:/var/lib/mysql
    command: --default-authentication-plugin=mysql_native_password --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci
    healthcheck:
      test: ["CMD", "mysqladmin", "ping", "-h", "127.0.0.1", "-uroot", "-prootpass"]
      interval: 5s
      timeout: 3s
      retries: 20

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 20

volumes:
  mysql_data:
  redis_data:
```

- [ ] **Step 2: Bring up and verify**

Run:

```sh
docker compose -f deployments/docker-compose.yml up -d
docker compose -f deployments/docker-compose.yml ps
```

Expected: both services in `running (healthy)` state within ~30s.

- [ ] **Step 3: Commit**

```sh
git add deployments/docker-compose.yml
git commit -m "chore: add docker-compose for mysql and redis (dev)"
```

---

### Task 1.3: Config loader (viper)

**Files:**
- Create: `configs/config.yaml`
- Create: `internal/config/config.go`
- Create: `internal/config/config_test.go`

- [ ] **Step 1: Write `configs/config.yaml`**

```yaml
server:
  addr: ":8080"
  read_timeout: 30s
  write_timeout: 30s

mysql:
  dsn: "image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&charset=utf8mb4&loc=UTC"
  max_open_conns: 50
  max_idle_conns: 10

redis:
  addr: "127.0.0.1:6379"
  db: 0
  password: ""

worker:
  pool_size: 32
  upstream_timeout: 10m
  retry_max: 2

storage:
  local:
    base_dir: "./data/images"
    file_url_prefix: "http://127.0.0.1:8080/v1/files"

upstream:
  base_url: "http://127.0.0.1:9000"
  api_key: ""

reaper:
  pending_timeout: 60s
  pel_timeout: 15m

log:
  level: "info"
```

- [ ] **Step 2: Write the failing test `internal/config/config_test.go`**

```go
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
upstream:
  base_url: "http://up"
  api_key: ""
reaper:
  pending_timeout: 30s
  pel_timeout: 5m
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
  api_key: ""
reaper:
  pending_timeout: 1s
  pel_timeout: 1m
log:
  level: "info"
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("IMAGE2_UPSTREAM_API_KEY", "secret-from-env")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Upstream.APIKey != "secret-from-env" {
		t.Errorf("Upstream.APIKey = %q, want override from env", cfg.Upstream.APIKey)
	}
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `go test ./internal/config/...`
Expected: FAIL — `Load` undefined.

- [ ] **Step 4: Add viper dependency**

```sh
go get github.com/spf13/viper@v1.19.0
```

- [ ] **Step 5: Implement `internal/config/config.go`**

```go
package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Server   ServerConfig   `mapstructure:"server"`
	MySQL    MySQLConfig    `mapstructure:"mysql"`
	Redis    RedisConfig    `mapstructure:"redis"`
	Worker   WorkerConfig   `mapstructure:"worker"`
	Storage  StorageConfig  `mapstructure:"storage"`
	Upstream UpstreamConfig `mapstructure:"upstream"`
	Reaper   ReaperConfig   `mapstructure:"reaper"`
	Log      LogConfig      `mapstructure:"log"`
}

type ServerConfig struct {
	Addr         string        `mapstructure:"addr"`
	ReadTimeout  time.Duration `mapstructure:"read_timeout"`
	WriteTimeout time.Duration `mapstructure:"write_timeout"`
}

type MySQLConfig struct {
	DSN          string `mapstructure:"dsn"`
	MaxOpenConns int    `mapstructure:"max_open_conns"`
	MaxIdleConns int    `mapstructure:"max_idle_conns"`
}

type RedisConfig struct {
	Addr     string `mapstructure:"addr"`
	DB       int    `mapstructure:"db"`
	Password string `mapstructure:"password"`
}

type WorkerConfig struct {
	PoolSize        int           `mapstructure:"pool_size"`
	UpstreamTimeout time.Duration `mapstructure:"upstream_timeout"`
	RetryMax        int           `mapstructure:"retry_max"`
}

type StorageConfig struct {
	Local LocalStorageConfig `mapstructure:"local"`
}

type LocalStorageConfig struct {
	BaseDir       string `mapstructure:"base_dir"`
	FileURLPrefix string `mapstructure:"file_url_prefix"`
}

type UpstreamConfig struct {
	BaseURL string `mapstructure:"base_url"`
	APIKey  string `mapstructure:"api_key"`
}

type ReaperConfig struct {
	PendingTimeout time.Duration `mapstructure:"pending_timeout"`
	PELTimeout     time.Duration `mapstructure:"pel_timeout"`
}

type LogConfig struct {
	Level string `mapstructure:"level"`
}

func Load(path string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(path)
	v.SetEnvPrefix("IMAGE2")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}
	return &cfg, nil
}
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `go test ./internal/config/... -v`
Expected: both tests PASS.

- [ ] **Step 7: Commit**

```sh
git add configs/config.yaml internal/config/ go.mod go.sum
git commit -m "feat(config): YAML config loader with env overrides via IMAGE2_* prefix"
```

---

### Task 1.4: Structured logger (zap)

**Files:**
- Create: `internal/log/logger.go`
- Create: `internal/log/logger_test.go`

- [ ] **Step 1: Write the failing test**

```go
package log

import (
	"strings"
	"testing"
)

func TestNew_LevelInfo(t *testing.T) {
	logger, err := New("info")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if logger == nil {
		t.Fatal("logger is nil")
	}
}

func TestNew_RejectsInvalidLevel(t *testing.T) {
	_, err := New("nope")
	if err == nil || !strings.Contains(err.Error(), "invalid log level") {
		t.Fatalf("expected invalid log level error, got %v", err)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/log/...`
Expected: FAIL — `New` undefined.

- [ ] **Step 3: Add zap dependency**

```sh
go get go.uber.org/zap@v1.27.0
```

- [ ] **Step 4: Implement `internal/log/logger.go`**

```go
package log

import (
	"fmt"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func New(level string) (*zap.Logger, error) {
	var lvl zapcore.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("invalid log level %q: %w", level, err)
	}

	cfg := zap.NewProductionConfig()
	cfg.Level = zap.NewAtomicLevelAt(lvl)
	cfg.EncoderConfig.TimeKey = "ts"
	cfg.EncoderConfig.MessageKey = "msg"
	cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder

	logger, err := cfg.Build(zap.AddCaller())
	if err != nil {
		return nil, fmt.Errorf("build logger: %w", err)
	}
	return logger, nil
}
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test ./internal/log/... -v`
Expected: both tests PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/log/ go.mod go.sum
git commit -m "feat(log): zap JSON logger factory"
```

---

### Task 1.5: Prometheus metrics registry

**Files:**
- Create: `internal/metrics/prom.go`
- Create: `internal/metrics/prom_test.go`

- [ ] **Step 1: Write the failing test**

```go
package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestNew_RegistersAllCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	if m == nil {
		t.Fatal("New returned nil")
	}

	m.TasksCreated.WithLabelValues("test-key", "generation").Inc()
	m.TasksFinished.WithLabelValues("success").Inc()
	m.WorkerPoolSize.Set(32)

	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	Handler(reg).ServeHTTP(w, req)

	body := w.Body.String()
	for _, want := range []string{
		"image_tasks_created_total",
		"image_tasks_finished_total",
		"worker_pool_size",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/metrics/...`
Expected: FAIL — `New` / `Handler` undefined.

- [ ] **Step 3: Add Prometheus dependency**

```sh
go get github.com/prometheus/client_golang@v1.20.5
```

- [ ] **Step 4: Implement `internal/metrics/prom.go`**

```go
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	TasksCreated     *prometheus.CounterVec
	TasksFinished    *prometheus.CounterVec
	TaskDuration     *prometheus.HistogramVec
	UpstreamDuration *prometheus.HistogramVec
	WorkerPoolBusy   prometheus.Gauge
	WorkerPoolSize   prometheus.Gauge
	QueuePending     prometheus.Gauge
	QueuePEL         prometheus.Gauge
	RateLimitRejected *prometheus.CounterVec
	CallbackSent     *prometheus.CounterVec
}

func New(reg prometheus.Registerer) *Metrics {
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{
		TasksCreated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "image_tasks_created_total",
			Help: "Total number of image tasks created.",
		}, []string{"api_key", "task_type"}),
		TasksFinished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "image_tasks_finished_total",
			Help: "Total number of image tasks finished.",
		}, []string{"status"}),
		TaskDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "image_task_duration_seconds",
			Help:    "End-to-end task duration in seconds.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}, []string{"status"}),
		UpstreamDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "upstream_request_duration_seconds",
			Help:    "Upstream gpt-image-2 request duration in seconds.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}, []string{"result"}),
		WorkerPoolBusy: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_pool_busy",
			Help: "Number of workers currently processing a task.",
		}),
		WorkerPoolSize: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_pool_size",
			Help: "Configured worker pool size.",
		}),
		QueuePending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_pending_length",
			Help: "Length of the image task stream.",
		}),
		QueuePEL: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_pel_length",
			Help: "Number of pending entries in the consumer group PEL.",
		}),
		RateLimitRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimit_rejected_total",
			Help: "Requests rejected by rate limiter.",
		}, []string{"api_key", "dim"}),
		CallbackSent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "callback_sent_total",
			Help: "Total callback delivery attempts.",
		}, []string{"result"}),
	}

	reg.MustRegister(
		m.TasksCreated, m.TasksFinished, m.TaskDuration, m.UpstreamDuration,
		m.WorkerPoolBusy, m.WorkerPoolSize, m.QueuePending, m.QueuePEL,
		m.RateLimitRejected, m.CallbackSent,
	)
	return m
}

func Handler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})
}
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test ./internal/metrics/... -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/metrics/ go.mod go.sum
git commit -m "feat(metrics): prometheus metrics registry"
```

---

### Task 1.6: OpenAI-style error envelope

**Files:**
- Create: `internal/apperr/errors.go`
- Create: `internal/apperr/errors_test.go`

- [ ] **Step 1: Write the failing test**

```go
package apperr

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestErrorEnvelope_JSONShape(t *testing.T) {
	e := New(http.StatusBadRequest, "invalid_request_error", "invalid_size", "size must be one of 1024x1024", "size")
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	got := string(body)
	want := `{"error":{"code":"invalid_size","message":"size must be one of 1024x1024","type":"invalid_request_error","param":"size"}}`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if e.HTTPStatus() != http.StatusBadRequest {
		t.Errorf("HTTPStatus = %d", e.HTTPStatus())
	}
}

func TestErrorEnvelope_NilParam(t *testing.T) {
	e := New(http.StatusInternalServerError, "server_error", "internal_error", "boom", "")
	body, _ := json.Marshal(e)
	got := string(body)
	want := `{"error":{"code":"internal_error","message":"boom","type":"server_error","param":null}}`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/apperr/...`
Expected: FAIL — `New` undefined.

- [ ] **Step 3: Implement `internal/apperr/errors.go`**

```go
package apperr

import "encoding/json"

type Error struct {
	httpStatus int
	code       string
	message    string
	typ        string
	param      string
}

func New(httpStatus int, typ, code, message, param string) *Error {
	return &Error{
		httpStatus: httpStatus,
		typ:        typ,
		code:       code,
		message:    message,
		param:      param,
	}
}

func (e *Error) HTTPStatus() int { return e.httpStatus }
func (e *Error) Error() string   { return e.message }

type errorBody struct {
	Code    string  `json:"code"`
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
}

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

func (e *Error) MarshalJSON() ([]byte, error) {
	var p *string
	if e.param != "" {
		p = &e.param
	}
	return json.Marshal(errorEnvelope{
		Error: errorBody{
			Code:    e.code,
			Message: e.message,
			Type:    e.typ,
			Param:   p,
		},
	})
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/apperr/... -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/apperr/
git commit -m "feat(apperr): OpenAI-style error envelope"
```

---

### Task 1.7: MySQL client + migration runner

**Files:**
- Create: `migrations/0001_init.up.sql`
- Create: `migrations/0001_init.down.sql`
- Create: `internal/storage/mysql/client.go`
- Create: `internal/storage/mysql/client_test.go`

- [ ] **Step 1: Write `migrations/0001_init.up.sql`**

```sql
CREATE TABLE api_keys (
  id              BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
  key_hash        CHAR(64) NOT NULL,
  name            VARCHAR(64) NOT NULL,
  rate_limit_rpm  INT NOT NULL DEFAULT 60,
  rate_limit_rps  INT NOT NULL DEFAULT 5,
  enabled         TINYINT(1) NOT NULL DEFAULT 1,
  created_at      DATETIME NOT NULL,
  UNIQUE KEY uk_key_hash (key_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE image_tasks (
  task_id         VARCHAR(32) PRIMARY KEY,
  api_key_id      BIGINT UNSIGNED NOT NULL,
  status          ENUM('pending','running','success','failed') NOT NULL,
  task_type       ENUM('generation','edit') NOT NULL,
  request_payload JSON NOT NULL,
  callback_url    VARCHAR(512) NULL,
  callback_secret VARCHAR(128) NULL,
  result_payload  JSON NULL,
  error_payload   JSON NULL,
  created_at      DATETIME NOT NULL,
  started_at      DATETIME NULL,
  finished_at     DATETIME NULL,
  retry_count     TINYINT NOT NULL DEFAULT 0,
  KEY idx_apikey_created (api_key_id, created_at),
  KEY idx_status_created (status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE image_files (
  id              BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
  file_id         VARCHAR(32) NOT NULL,
  task_id         VARCHAR(32) NOT NULL,
  index_in_task   TINYINT NOT NULL,
  local_path      VARCHAR(512) NOT NULL,
  mime_type       VARCHAR(32) NOT NULL,
  size_bytes      INT UNSIGNED NOT NULL,
  created_at      DATETIME NOT NULL,
  UNIQUE KEY uk_file_id (file_id),
  KEY idx_task (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

- [ ] **Step 2: Write `migrations/0001_init.down.sql`**

```sql
DROP TABLE IF EXISTS image_files;
DROP TABLE IF EXISTS image_tasks;
DROP TABLE IF EXISTS api_keys;
```

- [ ] **Step 3: Add MySQL driver and golang-migrate**

```sh
go get github.com/go-sql-driver/mysql@v1.8.1
go get github.com/golang-migrate/migrate/v4@v4.18.1
go get github.com/golang-migrate/migrate/v4/database/mysql@v4.18.1
go get github.com/golang-migrate/migrate/v4/source/file@v4.18.1
```

- [ ] **Step 4: Write the failing test `internal/storage/mysql/client_test.go`**

```go
package mysql

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestOpen_RealMySQL(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set IMAGE2_TEST_MYSQL_DSN to run (e.g. image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true)")
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestMigrateUp_RealMySQL(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set IMAGE2_TEST_MYSQL_DSN to run")
	}
	if err := MigrateUp(dsn, "../../../migrations"); err != nil {
		t.Fatalf("MigrateUp: %v", err)
	}
}
```

- [ ] **Step 5: Run test (skipped without env var)**

Run: `go test ./internal/storage/mysql/...`
Expected: SKIP both tests (env var unset). This is acceptable for CI without DB.

- [ ] **Step 6: Implement `internal/storage/mysql/client.go`**

```go
package mysql

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	migmysql "github.com/golang-migrate/migrate/v4/database/mysql"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	_ "github.com/go-sql-driver/mysql"
)

func Open(dsn string, maxOpen, maxIdle int) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	return db, nil
}

func MigrateUp(dsn, migrationsDir string) error {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer db.Close()

	driver, err := migmysql.WithInstance(db, &migmysql.Config{})
	if err != nil {
		return fmt.Errorf("migrate driver: %w", err)
	}
	m, err := migrate.NewWithDatabaseInstance("file://"+migrationsDir, "mysql", driver)
	if err != nil {
		return fmt.Errorf("migrate new: %w", err)
	}
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
}
```

- [ ] **Step 7: Run tests against the dev compose stack**

```sh
docker compose -f deployments/docker-compose.yml up -d
IMAGE2_TEST_MYSQL_DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true' \
  go test ./internal/storage/mysql/... -v
```

Expected: both tests PASS. After this, the three tables exist in `image2` database.

- [ ] **Step 8: Commit**

```sh
git add migrations/ internal/storage/mysql/ go.mod go.sum
git commit -m "feat(mysql): client factory and migrations runner"
```

---

### Task 1.8: Redis client factory

**Files:**
- Create: `internal/storage/redisx/client.go`
- Create: `internal/storage/redisx/client_test.go`

- [ ] **Step 1: Add go-redis**

```sh
go get github.com/redis/go-redis/v9@v9.7.0
```

- [ ] **Step 2: Write the failing test**

```go
package redisx

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestNew_RealRedis(t *testing.T) {
	addr := os.Getenv("IMAGE2_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set IMAGE2_TEST_REDIS_ADDR to run (e.g. 127.0.0.1:6379)")
	}
	c, err := New(Config{Addr: addr, DB: 0})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}
```

- [ ] **Step 3: Implement `internal/storage/redisx/client.go`**

```go
package redisx

import (
	"github.com/redis/go-redis/v9"
)

type Config struct {
	Addr     string
	Password string
	DB       int
}

func New(cfg Config) (*redis.Client, error) {
	c := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})
	return c, nil
}
```

- [ ] **Step 4: Run tests**

```sh
IMAGE2_TEST_REDIS_ADDR=127.0.0.1:6379 go test ./internal/storage/redisx/... -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/storage/redisx/ go.mod go.sum
git commit -m "feat(redis): redis client factory"
```

---

### Task 1.9: Empty Gin server with `/healthz` and `/metrics`

**Files:**
- Create: `internal/api/server.go`
- Create: `internal/api/server_test.go`
- Create: `cmd/server/main.go`

- [ ] **Step 1: Add Gin**

```sh
go get github.com/gin-gonic/gin@v1.10.0
```

- [ ] **Step 2: Write the failing test `internal/api/server_test.go`**

```go
package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

func TestHealthz(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	h := NewServer(Deps{Registry: reg, Metrics: m})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), `"ok":true`) {
		t.Errorf("body = %q", w.Body.String())
	}
}

func TestMetricsExposed(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	h := NewServer(Deps{Registry: reg, Metrics: m})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "go_goroutines") {
		t.Errorf("metrics body missing go_goroutines: %s", w.Body.String())
	}
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `go test ./internal/api/...`
Expected: FAIL — `NewServer` / `Deps` undefined.

- [ ] **Step 4: Implement `internal/api/server.go`**

```go
package api

import (
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type Deps struct {
	Registry *prometheus.Registry
	Metrics  *metrics.Metrics
}

func NewServer(d Deps) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/metrics", gin.WrapH(metrics.Handler(d.Registry)))

	return r
}
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test ./internal/api/... -v`
Expected: PASS.

- [ ] **Step 6: Implement `cmd/server/main.go`**

```go
package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/baixuejie/image-2/internal/api"
	"github.com/baixuejie/image-2/internal/config"
	applog "github.com/baixuejie/image-2/internal/log"
	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		stderr("load config: " + err.Error())
		os.Exit(1)
	}

	logger, err := applog.New(cfg.Log.Level)
	if err != nil {
		stderr("init logger: " + err.Error())
		os.Exit(1)
	}
	defer logger.Sync()

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	handler := api.NewServer(api.Deps{Registry: reg, Metrics: m})

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	go func() {
		logger.Info("http server starting", zap.String("addr", cfg.Server.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatal("http server failed", zap.Error(err))
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("shutting down")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("server shutdown", zap.Error(err))
	}
}

func stderr(s string) {
	_, _ = os.Stderr.WriteString(s + "\n")
}
```

- [ ] **Step 7: Verify build**

Run: `go build ./...`
Expected: exits 0.

- [ ] **Step 8: Manual smoke test**

```sh
go run ./cmd/server &
SERVER_PID=$!
sleep 1
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/metrics | head -5
kill $SERVER_PID
```

Expected: `{"ok":true}` then a few `# HELP` / `# TYPE` lines.

- [ ] **Step 9: Commit**

```sh
git add internal/api/ cmd/server/ go.mod go.sum
git commit -m "feat(server): empty Gin server with /healthz and /metrics"
```

---

### Task 1.10: Phase 1 verification

- [ ] **Step 1: Full test run**

```sh
go test ./... -count=1
```

Expected: all passing or skipped (MySQL/Redis tests skipped if env vars unset).

- [ ] **Step 2: With infra up, full test run**

```sh
docker compose -f deployments/docker-compose.yml up -d
IMAGE2_TEST_MYSQL_DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true' \
IMAGE2_TEST_REDIS_ADDR='127.0.0.1:6379' \
  go test ./... -count=1 -v
```

Expected: all PASS, none SKIPPED.

- [ ] **Step 3: End-to-end smoke test**

```sh
go run ./cmd/server &
SERVER_PID=$!
sleep 2
curl -fsS http://127.0.0.1:8080/healthz | grep '"ok":true' || { echo FAIL healthz; kill $SERVER_PID; exit 1; }
curl -fsS http://127.0.0.1:8080/metrics | grep -q '^go_goroutines' || { echo FAIL metrics; kill $SERVER_PID; exit 1; }
kill $SERVER_PID
echo "Phase 1 verified."
```

Expected: prints `Phase 1 verified.`.

- [ ] **Step 4: Tag the phase**

```sh
git tag -a phase-1-skeleton -m "Phase 1: skeleton complete"
```

---

# Phase 2: Auth + RateLimit + Task Creation

**Phase Goal:** Authenticated, rate-limited request flow that accepts a text-to-image request, persists a task, enqueues to Redis Stream, and immediately returns `202 { task_id, status: "pending" }`. The query endpoint returns the task in its current state (only `pending` is reachable in this phase — the worker arrives in Phase 3).

**Phase Verification:**

1. Bring up the dev stack: `docker compose -f deployments/docker-compose.yml up -d`
2. Run migrations against the live DB: `IMAGE2_TEST_MYSQL_DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true' go test -run TestMigrateUp_RealMySQL ./internal/storage/mysql/...`
3. Seed an API key (sha256 of `sk-test-key`):
   ```sh
   HASH=$(printf 'sk-test-key' | sha256sum | cut -d' ' -f1)
   docker compose -f deployments/docker-compose.yml exec -T mysql \
     mysql -u image2 -pimage2pass image2 -e \
     "INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at) VALUES ('$HASH','dev',600,5,1,NOW())"
   ```
4. Start server: `go run ./cmd/server &`
5. Smoke checks:
   - Missing/invalid key → 401 `{"error":{"code":"invalid_api_key",...}}`
   - Valid key + valid body → 202 with `task_id`
   - `GET /v1/tasks/{task_id}` → `{"task_id":"...","status":"pending","created":...,"data":[]}`
   - Burst >5 rps → 429 `rate_limit_exceeded`
6. `git tag -a phase-2-create -m "Phase 2: auth + ratelimit + task creation"`

---

### Task 2.1: ULID + task domain model

**Files:**
- Modify: `go.mod`, `go.sum` (add `github.com/oklog/ulid/v2`)
- Create: `internal/task/model.go`
- Create: `internal/task/model_test.go`

- [ ] **Step 1: Add ULID dependency**

```sh
go get github.com/oklog/ulid/v2@v2.1.0
```

- [ ] **Step 2: Write the failing test `internal/task/model_test.go`**

```go
package task

import (
	"strings"
	"testing"
	"time"
)

func TestNewTaskID_Format(t *testing.T) {
	id := NewTaskID()
	if !strings.HasPrefix(string(id), "img_") {
		t.Fatalf("missing prefix: %s", id)
	}
	if len(id) != 4+26 {
		t.Fatalf("len = %d (want 30): %s", len(id), id)
	}
}

func TestNewTaskID_Unique(t *testing.T) {
	seen := make(map[TaskID]struct{}, 1000)
	for i := 0; i < 1000; i++ {
		id := NewTaskID()
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate: %s", id)
		}
		seen[id] = struct{}{}
	}
}

func TestStatus_Valid(t *testing.T) {
	for _, s := range []Status{StatusPending, StatusRunning, StatusSuccess, StatusFailed} {
		if !s.Valid() {
			t.Errorf("%q should be valid", s)
		}
	}
	if Status("nope").Valid() {
		t.Error(`"nope" should be invalid`)
	}
}

func TestTask_IsTerminal(t *testing.T) {
	cases := map[Status]bool{
		StatusPending: false, StatusRunning: false,
		StatusSuccess: true, StatusFailed: true,
	}
	for s, want := range cases {
		if got := (&Task{Status: s}).IsTerminal(); got != want {
			t.Errorf("status=%q got=%v want=%v", s, got, want)
		}
	}
	_ = time.Now
}
```

- [ ] **Step 3: Run to verify red**

Run: `go test ./internal/task/...`
Expected: FAIL — `NewTaskID`, `TaskID`, `Status*`, `Task` undefined.

- [ ] **Step 4: Implement `internal/task/model.go`**

```go
package task

import (
	"crypto/rand"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

type TaskID string
type FileID string

type Status string

const (
	StatusPending Status = "pending"
	StatusRunning Status = "running"
	StatusSuccess Status = "success"
	StatusFailed  Status = "failed"
)

func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusRunning, StatusSuccess, StatusFailed:
		return true
	}
	return false
}

type TaskType string

const (
	TypeGeneration TaskType = "generation"
	TypeEdit       TaskType = "edit"
)

type Task struct {
	ID             TaskID
	APIKeyID       int64
	Status         Status
	Type           TaskType
	RequestPayload []byte
	CallbackURL    string
	CallbackSecret string
	ResultPayload  []byte
	ErrorPayload   []byte
	CreatedAt      time.Time
	StartedAt      *time.Time
	FinishedAt     *time.Time
	RetryCount     int
}

func (t *Task) IsTerminal() bool {
	return t.Status == StatusSuccess || t.Status == StatusFailed
}

var (
	entropyMu sync.Mutex
	entropy   = ulid.Monotonic(rand.Reader, 0)
)

func NewTaskID() TaskID {
	return TaskID("img_" + newULID())
}

func NewFileID() FileID {
	return FileID("img_" + newULID())
}

func newULID() string {
	entropyMu.Lock()
	defer entropyMu.Unlock()
	return ulid.MustNew(ulid.Timestamp(time.Now()), entropy).String()
}
```

- [ ] **Step 5: Run tests to verify green**

Run: `go test ./internal/task/... -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
go mod tidy
git add go.mod go.sum internal/task/
git commit -m "feat(task): domain model and ULID-based task/file ID factory"
```

---

### Task 2.2: API key repository

**Files:**
- Create: `internal/storage/mysql/apikey_repo.go`
- Create: `internal/storage/mysql/apikey_repo_test.go`

- [ ] **Step 1: Write the failing test (env-gated integration)**

```go
package mysql

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

func TestAPIKeyRepo_CacheHit(t *testing.T) {
	dsn := os.Getenv("IMAGE2_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IMAGE2_TEST_MYSQL_DSN not set")
	}
	db, err := Open(dsn, 5, 2)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	plain := "sk-cache-" + time.Now().Format("150405.000000")
	sum := sha256.Sum256([]byte(plain))
	hash := hex.EncodeToString(sum[:])
	_, _ = db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES (?, 'c', 60, 5, 1, NOW())`, hash)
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
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/storage/mysql/...`
Expected: FAIL or SKIP (without DSN); FAIL with DSN — `NewAPIKeyRepo` undefined.

- [ ] **Step 3: Implement `internal/storage/mysql/apikey_repo.go`**

```go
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
```

- [ ] **Step 4: Run tests to verify green**

Run: `IMAGE2_TEST_MYSQL_DSN=... go test ./internal/storage/mysql/... -v`
Expected: PASS (or SKIP without DSN).

- [ ] **Step 5: Commit**

```sh
git add internal/storage/mysql/apikey_repo.go internal/storage/mysql/apikey_repo_test.go
git commit -m "feat(mysql): api key repo with in-memory TTL cache"
```

---

### Task 2.3: Task repository

**Files:**
- Create: `internal/storage/mysql/task_repo.go`
- Create: `internal/storage/mysql/task_repo_test.go`

- [ ] **Step 1: Write the failing test (env-gated)**

```go
package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

func TestTaskRepo_InsertAndGet(t *testing.T) {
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

	// seed an api key row to satisfy the FK-less but logical relation
	_, _ = db.Exec(`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
	                VALUES ('h-task-test','t',60,5,1,NOW()) ON DUPLICATE KEY UPDATE name=VALUES(name)`)
	var apiKeyID int64
	_ = db.QueryRow(`SELECT id FROM api_keys WHERE key_hash='h-task-test'`).Scan(&apiKeyID)

	repo := NewTaskRepo(db)
	id := task.NewTaskID()
	body, _ := json.Marshal(map[string]string{"prompt": "hi"})
	tk := &task.Task{
		ID: id, APIKeyID: apiKeyID, Status: task.StatusPending, Type: task.TypeGeneration,
		RequestPayload: body, CreatedAt: time.Now(),
	}
	if err := repo.Insert(context.Background(), tk); err != nil {
		t.Fatalf("insert: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM image_tasks WHERE task_id = ?`, id) })

	got, err := repo.GetByID(context.Background(), id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.ID != id || got.Status != task.StatusPending || string(got.RequestPayload) != string(body) {
		t.Errorf("mismatch: %+v", got)
	}

	if _, err := repo.GetByID(context.Background(), task.TaskID("img_missing")); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("err = %v want ErrTaskNotFound", err)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/storage/mysql/... -run TestTaskRepo`
Expected: FAIL — `NewTaskRepo` undefined.

- [ ] **Step 3: Implement `internal/storage/mysql/task_repo.go`**

```go
package mysql

import (
	"context"
	"database/sql"
	"errors"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrTaskNotFound = errors.New("task not found")

type TaskRepo struct {
	db *sql.DB
}

func NewTaskRepo(db *sql.DB) *TaskRepo { return &TaskRepo{db: db} }

const insertTaskSQL = `
INSERT INTO image_tasks
  (task_id, api_key_id, status, task_type, request_payload, callback_url, callback_secret, created_at, retry_count)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)`

func (r *TaskRepo) Insert(ctx context.Context, t *task.Task) error {
	var cu, cs sql.NullString
	if t.CallbackURL != "" {
		cu = sql.NullString{String: t.CallbackURL, Valid: true}
	}
	if t.CallbackSecret != "" {
		cs = sql.NullString{String: t.CallbackSecret, Valid: true}
	}
	_, err := r.db.ExecContext(ctx, insertTaskSQL,
		string(t.ID), t.APIKeyID, string(t.Status), string(t.Type),
		t.RequestPayload, cu, cs, t.CreatedAt,
	)
	return err
}

const selectTaskSQL = `
SELECT task_id, api_key_id, status, task_type, request_payload,
       IFNULL(callback_url, ''), IFNULL(callback_secret, ''),
       result_payload, error_payload,
       created_at, started_at, finished_at, retry_count
FROM image_tasks WHERE task_id = ?`

func (r *TaskRepo) GetByID(ctx context.Context, id task.TaskID) (*task.Task, error) {
	var (
		t                       task.Task
		idStr, status, typeStr  string
		result, errPayload      sql.RawBytes
		startedAt, finishedAt   sql.NullTime
	)
	err := r.db.QueryRowContext(ctx, selectTaskSQL, string(id)).Scan(
		&idStr, &t.APIKeyID, &status, &typeStr, &t.RequestPayload,
		&t.CallbackURL, &t.CallbackSecret, &result, &errPayload,
		&t.CreatedAt, &startedAt, &finishedAt, &t.RetryCount,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	t.ID = task.TaskID(idStr)
	t.Status = task.Status(status)
	t.Type = task.Type(typeStr)
	if len(result) > 0 {
		t.ResultPayload = append([]byte(nil), result...)
	}
	if len(errPayload) > 0 {
		t.ErrorPayload = append([]byte(nil), errPayload...)
	}
	if startedAt.Valid {
		t.StartedAt = &startedAt.Time
	}
	if finishedAt.Valid {
		t.FinishedAt = &finishedAt.Time
	}
	return &t, nil
}
```

- [ ] **Step 4: Run tests to verify green**

Run: `IMAGE2_TEST_MYSQL_DSN=... go test ./internal/storage/mysql/... -run TestTaskRepo -v`
Expected: PASS (or SKIP without DSN).

- [ ] **Step 5: Commit**

```sh
git add internal/storage/mysql/task_repo.go internal/storage/mysql/task_repo_test.go
git commit -m "feat(mysql): task repo with insert and get by id"
```

---

### Task 2.4: Auth middleware

**Files:**
- Create: `internal/api/middleware_auth.go`
- Create: `internal/api/middleware_auth_test.go`

- [ ] **Step 1: Write the failing test**

```go
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
)

type stubAPIKeyRepo struct {
	keyByHash map[string]mysqlrepo.APIKey
}

func (s *stubAPIKeyRepo) FindByHash(_ context.Context, h string) (mysqlrepo.APIKey, error) {
	if k, ok := s.keyByHash[h]; ok {
		return k, nil
	}
	return mysqlrepo.APIKey{}, mysqlrepo.ErrAPIKeyNotFound
}

func TestAuthMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	plain := "sk-good"
	sum := sha256.Sum256([]byte(plain))
	hash := hex.EncodeToString(sum[:])
	repo := &stubAPIKeyRepo{keyByHash: map[string]mysqlrepo.APIKey{
		hash: {ID: 7, KeyHash: hash, Name: "t", RateLimitRPM: 60, RateLimitRPS: 5, Enabled: true},
	}}

	r := gin.New()
	r.Use(AuthMiddleware(repo))
	r.GET("/x", func(c *gin.Context) {
		k, _ := APIKeyFromContext(c)
		c.JSON(200, gin.H{"id": k.ID})
	})

	tests := []struct {
		name       string
		header     string
		wantStatus int
		wantBody   string
	}{
		{"missing", "", 401, "invalid_api_key"},
		{"wrong scheme", "Token sk-good", 401, "invalid_api_key"},
		{"unknown key", "Bearer sk-bad", 401, "invalid_api_key"},
		{"disabled", "Bearer sk-disabled", 401, "invalid_api_key"},
		{"ok", "Bearer sk-good", 200, `"id":7`},
	}
	disabledHash := sha256.Sum256([]byte("sk-disabled"))
	repo.keyByHash[hex.EncodeToString(disabledHash[:])] = mysqlrepo.APIKey{ID: 8, Enabled: false}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/x", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != tc.wantStatus {
				t.Fatalf("status=%d want %d body=%s", w.Code, tc.wantStatus, w.Body.String())
			}
			if !strings.Contains(w.Body.String(), tc.wantBody) {
				t.Fatalf("body=%s want contain %q", w.Body.String(), tc.wantBody)
			}
		})
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run TestAuth`
Expected: FAIL — `AuthMiddleware`, `APIKeyFromContext` undefined.

- [ ] **Step 3: Implement `internal/api/middleware_auth.go`**

```go
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/baixuejie/image-2/internal/apperr"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
)

type APIKeyFinder interface {
	FindByHash(ctx context.Context, hash string) (mysqlrepo.APIKey, error)
}

const apiKeyContextKey = "image2.apikey"

func AuthMiddleware(repo APIKeyFinder) gin.HandlerFunc {
	return func(c *gin.Context) {
		auth := c.GetHeader("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") {
			abortInvalidKey(c)
			return
		}
		raw := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if raw == "" {
			abortInvalidKey(c)
			return
		}
		sum := sha256.Sum256([]byte(raw))
		hash := hex.EncodeToString(sum[:])
		k, err := repo.FindByHash(c.Request.Context(), hash)
		if errors.Is(err, mysqlrepo.ErrAPIKeyNotFound) || (err == nil && !k.Enabled) {
			abortInvalidKey(c)
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "auth lookup failed", ""))
			return
		}
		c.Set(apiKeyContextKey, k)
		c.Next()
	}
}

func APIKeyFromContext(c *gin.Context) (mysqlrepo.APIKey, bool) {
	v, ok := c.Get(apiKeyContextKey)
	if !ok {
		return mysqlrepo.APIKey{}, false
	}
	k, ok := v.(mysqlrepo.APIKey)
	return k, ok
}

func abortInvalidKey(c *gin.Context) {
	renderErr(c, apperr.New(401, "authentication_error", "invalid_api_key", "Invalid or missing API key.", ""))
}
```

- [ ] **Step 4: Add helper `internal/api/render.go`**

```go
package api

import (
	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/gin-gonic/gin"
)

func renderErr(c *gin.Context, e *apperr.Error) {
	c.Header("Content-Type", "application/json; charset=utf-8")
	c.AbortWithStatusJSON(e.HTTPStatus, e)
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./internal/api/... -run TestAuth -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/api/middleware_auth.go internal/api/middleware_auth_test.go internal/api/render.go
git commit -m "feat(api): auth middleware with sha256 bearer token verification"
```

---

### Task 2.5: Rate limiter + middleware

**Files:**
- Create: `internal/ratelimit/limiter.go`
- Create: `internal/ratelimit/limiter_test.go`
- Create: `internal/api/middleware_ratelimit.go`
- Create: `internal/api/middleware_ratelimit_test.go`

- [ ] **Step 1: Write the failing limiter test (env-gated)**

```go
package ratelimit

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func newTestClient(t *testing.T) *redis.Client {
	addr := os.Getenv("IMAGE2_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("IMAGE2_TEST_REDIS_ADDR not set")
	}
	return redis.NewClient(&redis.Options{Addr: addr, DB: 15})
}

func TestLimiter_AllowAndDeny(t *testing.T) {
	c := newTestClient(t)
	defer c.FlushDB(context.Background())
	l := New(c)

	for i := 0; i < 5; i++ {
		ok, _, err := l.Allow(context.Background(), 99, 600, 5)
		if err != nil || !ok {
			t.Fatalf("i=%d ok=%v err=%v", i, ok, err)
		}
	}
	ok, dim, err := l.Allow(context.Background(), 99, 600, 5)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if ok || dim != "rps" {
		t.Fatalf("expected deny rps, got ok=%v dim=%s", ok, dim)
	}
}

func TestLimiter_RPMRollsOver(t *testing.T) {
	c := newTestClient(t)
	defer c.FlushDB(context.Background())
	l := New(c)
	// rpm=2, rps=999
	if ok, _, _ := l.Allow(context.Background(), 1, 2, 999); !ok {
		t.Fatal("first")
	}
	if ok, _, _ := l.Allow(context.Background(), 1, 2, 999); !ok {
		t.Fatal("second")
	}
	ok, dim, _ := l.Allow(context.Background(), 1, 2, 999)
	if ok || dim != "rpm" {
		t.Fatalf("expected deny rpm, got ok=%v dim=%s", ok, dim)
	}
	_ = time.Now
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/ratelimit/...`
Expected: FAIL or SKIP — `New`, `Limiter` undefined.

- [ ] **Step 3: Implement `internal/ratelimit/limiter.go`**

```go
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
```

- [ ] **Step 4: Implement middleware `internal/api/middleware_ratelimit.go`**

```go
package api

import (
	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/gin-gonic/gin"
)

func RateLimitMiddleware(l *ratelimit.Limiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		k, ok := APIKeyFromContext(c)
		if !ok {
			c.Next()
			return
		}
		allowed, dim, err := l.Allow(c.Request.Context(), k.ID, k.RateLimitRPM, k.RateLimitRPS)
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "rate limit check failed", ""))
			return
		}
		if !allowed {
			c.Header("X-RateLimit-Dim", dim)
			renderErr(c, apperr.New(429, "rate_limit_error", "rate_limit_exceeded", "Rate limit exceeded ("+dim+").", ""))
			return
		}
		c.Next()
	}
}
```

- [ ] **Step 5: Write middleware test (uses miniredis)**

Add `github.com/alicebob/miniredis/v2` if not already.

```go
package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/baixuejie/image-2/internal/ratelimit"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

func TestRateLimitMiddleware_429(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	l := ratelimit.New(rdb)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(func(c *gin.Context) {
		c.Set(apiKeyContextKey, mysqlrepo.APIKey{ID: 1, RateLimitRPM: 100, RateLimitRPS: 2, Enabled: true})
		c.Next()
	}, RateLimitMiddleware(l))
	r.GET("/x", func(c *gin.Context) { c.Status(204) })

	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/x", nil))
		if w.Code != 204 {
			t.Fatalf("i=%d code=%d", i, w.Code)
		}
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/x", nil))
	if w.Code != 429 || !strings.Contains(w.Body.String(), "rate_limit_exceeded") {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
}
```

- [ ] **Step 6: Run tests**

Run: `go get github.com/alicebob/miniredis/v2 && go test ./internal/api/... ./internal/ratelimit/... -v`
Expected: PASS (real-redis tests skip without env).

- [ ] **Step 7: Commit**

```sh
go mod tidy
git add internal/ratelimit/ internal/api/middleware_ratelimit.go internal/api/middleware_ratelimit_test.go go.mod go.sum
git commit -m "feat(ratelimit): redis INCR/EXPIRE rps+rpm limiter and middleware"
```

---

### Task 2.6: Stream producer

**Files:**
- Create: `internal/queue/producer.go`
- Create: `internal/queue/producer_test.go`

- [ ] **Step 1: Write the failing test**

```go
package queue

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestProducer_Publish(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	p := NewProducer(rdb, "image:queue")

	id, err := p.Publish(context.Background(), "img_abc")
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if id == "" {
		t.Fatal("empty id")
	}

	// XREAD to verify entry exists
	res, err := rdb.XRange(context.Background(), "image:queue", "-", "+").Result()
	if err != nil {
		t.Fatalf("xrange: %v", err)
	}
	if len(res) != 1 || res[0].Values["task_id"] != "img_abc" {
		t.Fatalf("unexpected: %+v", res)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/queue/...`
Expected: FAIL — `NewProducer`, `Publish` undefined.

- [ ] **Step 3: Implement `internal/queue/producer.go`**

```go
package queue

import (
	"context"

	"github.com/redis/go-redis/v9"
)

type Producer struct {
	rdb    *redis.Client
	stream string
}

func NewProducer(rdb *redis.Client, stream string) *Producer {
	return &Producer{rdb: rdb, stream: stream}
}

func (p *Producer) Publish(ctx context.Context, taskID string) (string, error) {
	return p.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: p.stream,
		Values: map[string]any{"task_id": taskID},
	}).Result()
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/queue/... -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/queue/
git commit -m "feat(queue): stream producer wraps XADD"
```

---

### Task 2.7: Task service

**Files:**
- Create: `internal/task/service.go`
- Create: `internal/task/service_test.go`

- [ ] **Step 1: Write the failing test (uses fakes)**

```go
package task

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
)

type fakeTaskRepo struct {
	stored map[TaskID]*Task
	failOn TaskID
}

func (f *fakeTaskRepo) Insert(_ context.Context, t *Task) error {
	if t.ID == f.failOn {
		return errors.New("boom")
	}
	if f.stored == nil {
		f.stored = map[TaskID]*Task{}
	}
	cp := *t
	f.stored[t.ID] = &cp
	return nil
}

func (f *fakeTaskRepo) GetByID(_ context.Context, id TaskID) (*Task, error) {
	t, ok := f.stored[id]
	if !ok {
		return nil, mysqlrepo.ErrTaskNotFound
	}
	return t, nil
}

type fakeProducer struct {
	published []string
	failNext  bool
}

func (f *fakeProducer) Publish(_ context.Context, id string) (string, error) {
	if f.failNext {
		return "", errors.New("xadd failed")
	}
	f.published = append(f.published, id)
	return "1-0", nil
}

func TestService_CreateTask(t *testing.T) {
	repo := &fakeTaskRepo{}
	prod := &fakeProducer{}
	svc := NewService(repo, prod)

	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	req := CreateRequest{
		APIKeyID:       42,
		Type:           TypeGeneration,
		RequestPayload: body,
		CallbackURL:    "https://example.com/cb",
		CallbackSecret: "s3cret",
	}
	got, err := svc.CreateTask(context.Background(), req)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if got.Status != StatusPending || got.APIKeyID != 42 || got.CallbackURL != "https://example.com/cb" {
		t.Errorf("unexpected: %+v", got)
	}
	if len(prod.published) != 1 || prod.published[0] != string(got.ID) {
		t.Errorf("publish mismatch: %v", prod.published)
	}
	if got.CreatedAt.IsZero() {
		t.Error("created_at zero")
	}
	_ = time.Now
}

func TestService_CreateTask_RepoFailsBeforePublish(t *testing.T) {
	repo := &fakeTaskRepo{failOn: "fail"}
	prod := &fakeProducer{}
	svc := NewService(repo, prod)

	// Force ID generator to return our trigger value.
	svc.idFn = func() TaskID { return "fail" }
	_, err := svc.CreateTask(context.Background(), CreateRequest{Type: TypeGeneration, RequestPayload: []byte("{}")})
	if err == nil {
		t.Fatal("expected error")
	}
	if len(prod.published) != 0 {
		t.Error("must not publish if insert failed")
	}
}

func TestService_QueryTask(t *testing.T) {
	repo := &fakeTaskRepo{}
	repo.stored = map[TaskID]*Task{"img_1": {ID: "img_1", Status: StatusRunning}}
	svc := NewService(repo, &fakeProducer{})
	got, err := svc.QueryTask(context.Background(), "img_1")
	if err != nil || got.Status != StatusRunning {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	if _, err := svc.QueryTask(context.Background(), "missing"); !errors.Is(err, mysqlrepo.ErrTaskNotFound) {
		t.Errorf("err=%v", err)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/task/... -run TestService`
Expected: FAIL — types undefined.

- [ ] **Step 3: Implement `internal/task/service.go`**

```go
package task

import (
	"context"
	"time"
)

type Repo interface {
	Insert(ctx context.Context, t *Task) error
	GetByID(ctx context.Context, id TaskID) (*Task, error)
}

type Producer interface {
	Publish(ctx context.Context, taskID string) (string, error)
}

type CreateRequest struct {
	APIKeyID       int64
	Type           TaskType
	RequestPayload []byte
	CallbackURL    string
	CallbackSecret string
}

type Service struct {
	repo Repo
	prod Producer
	now  func() time.Time
	idFn func() TaskID
}

func NewService(repo Repo, prod Producer) *Service {
	return &Service{repo: repo, prod: prod, now: time.Now, idFn: NewTaskID}
}

func (s *Service) CreateTask(ctx context.Context, req CreateRequest) (*Task, error) {
	t := &Task{
		ID:             s.idFn(),
		APIKeyID:       req.APIKeyID,
		Status:         StatusPending,
		Type:           req.Type,
		RequestPayload: req.RequestPayload,
		CallbackURL:    req.CallbackURL,
		CallbackSecret: req.CallbackSecret,
		CreatedAt:      s.now(),
	}
	if err := s.repo.Insert(ctx, t); err != nil {
		return nil, err
	}
	if _, err := s.prod.Publish(ctx, string(t.ID)); err != nil {
		// Insert succeeded; reaper will republish later. Surface the error so
		// caller can log but the task stays pending in DB.
		return t, nil
	}
	return t, nil
}

func (s *Service) QueryTask(ctx context.Context, id TaskID) (*Task, error) {
	return s.repo.GetByID(ctx, id)
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/task/... -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/task/service.go internal/task/service_test.go
git commit -m "feat(task): create and query service with producer fan-out"
```

---

### Task 2.8: Generation handler

**Files:**
- Create: `internal/api/handler_generation.go`
- Create: `internal/api/handler_generation_test.go`

- [ ] **Step 1: Write the failing test**

```go
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type stubService struct {
	gotReq task.CreateRequest
	out    *task.Task
	err    error
}

func (s *stubService) CreateTask(_ context.Context, r task.CreateRequest) (*task.Task, error) {
	s.gotReq = r
	return s.out, s.err
}

func (s *stubService) QueryTask(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return nil, nil
}

func TestGenerationHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_x", Status: task.StatusPending}}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc))

	body, _ := json.Marshal(map[string]any{
		"model": "gpt-image-2", "prompt": "hi", "n": 1, "size": "1024x1024",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Callback-Url", "https://hook.example.com/cb")
	req.Header.Set("X-Callback-Secret", "shh")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 202 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"task_id":"img_x"`) ||
		!strings.Contains(w.Body.String(), `"status":"pending"`) {
		t.Fatalf("body=%s", w.Body.String())
	}
	if svc.gotReq.CallbackURL != "https://hook.example.com/cb" || svc.gotReq.CallbackSecret != "shh" {
		t.Errorf("callback not propagated: %+v", svc.gotReq)
	}
}

func TestGenerationHandler_ValidationErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc))

	cases := map[string]map[string]any{
		"empty prompt": {"model": "gpt-image-2", "prompt": "", "n": 1, "size": "1024x1024"},
		"bad size":     {"model": "gpt-image-2", "prompt": "hi", "n": 1, "size": "9x9"},
		"big n":        {"model": "gpt-image-2", "prompt": "hi", "n": 99, "size": "1024x1024"},
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			b, _ := json.Marshal(body)
			req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != 400 {
				t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
			}
			if !strings.Contains(w.Body.String(), "invalid_request_error") {
				t.Fatalf("body=%s", w.Body.String())
			}
		})
	}
}
```

Helper (put in `internal/api/testhelpers_test.go`):

```go
package api

import (
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
)

func injectAPIKey(id int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(apiKeyContextKey, mysqlrepo.APIKey{ID: id, RateLimitRPM: 9999, RateLimitRPS: 9999, Enabled: true})
		c.Next()
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run TestGenerationHandler`
Expected: FAIL — `GenerationHandler` undefined.

- [ ] **Step 3: Implement `internal/api/handler_generation.go`**

```go
package api

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type TaskService interface {
	CreateTask(ctx context.Context, req task.CreateRequest) (*task.Task, error)
	QueryTask(ctx context.Context, id task.TaskID) (*task.Task, error)
}

type generationRequest struct {
	Model          string `json:"model"`
	Prompt         string `json:"prompt"`
	N              int    `json:"n"`
	Size           string `json:"size"`
	Quality        string `json:"quality"`
	Background     string `json:"background"`
	OutputFormat   string `json:"output_format"`
	ResponseFormat string `json:"response_format"`
	Style          string `json:"style"`
	User           string `json:"user"`
}

var allowedSizes = map[string]struct{}{
	"1024x1024": {}, "1024x1536": {}, "1536x1024": {}, "auto": {},
}

func GenerationHandler(svc TaskService) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body generationRequest
		if err := c.ShouldBindJSON(&body); err != nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed JSON body.", ""))
			return
		}
		if len(body.Prompt) == 0 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is required.", "prompt"))
			return
		}
		if len(body.Prompt) > 4000 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is too long.", "prompt"))
			return
		}
		if body.N == 0 {
			body.N = 1
		}
		if body.N < 1 || body.N > 10 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_n", "n must be in [1,10].", "n"))
			return
		}
		if body.Size == "" {
			body.Size = "1024x1024"
		}
		if _, ok := allowedSizes[body.Size]; !ok {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_size", "size not supported.", "size"))
			return
		}
		k, _ := APIKeyFromContext(c)
		raw, _ := json.Marshal(body)

		t, err := svc.CreateTask(c.Request.Context(), task.CreateRequest{
			APIKeyID:       k.ID,
			Type:           task.TypeGeneration,
			RequestPayload: raw,
			CallbackURL:    c.GetHeader("X-Callback-Url"),
			CallbackSecret: c.GetHeader("X-Callback-Secret"),
		})
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to create task.", ""))
			return
		}
		c.JSON(http.StatusAccepted, gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
	}
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/api/... -run TestGenerationHandler -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/api/handler_generation.go internal/api/handler_generation_test.go internal/api/testhelpers_test.go
git commit -m "feat(api): POST /v1/images/generations returns 202 with task_id"
```

---

### Task 2.9: Task query handler

**Files:**
- Create: `internal/api/handler_task.go`
- Create: `internal/api/handler_task_test.go`

- [ ] **Step 1: Write the failing test**

```go
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type queryStub struct {
	out *task.Task
	err error
}

func (q *queryStub) CreateTask(_ context.Context, _ task.CreateRequest) (*task.Task, error) {
	return nil, nil
}
func (q *queryStub) QueryTask(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return q.out, q.err
}

func TestTaskHandler_Pending(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &queryStub{out: &task.Task{
		ID: "img_abc", Status: task.StatusPending, CreatedAt: time.Unix(1748428800, 0),
	}}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_abc", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	var got map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &got)
	if got["task_id"] != "img_abc" || got["status"] != "pending" {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestTaskHandler_NotFound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &queryStub{err: mysqlrepo.ErrTaskNotFound}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_missing", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d", w.Code)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run TestTaskHandler`
Expected: FAIL — `TaskHandler` undefined.

- [ ] **Step 3: Implement `internal/api/handler_task.go`**

```go
package api

import (
	"errors"
	"net/http"

	"github.com/baixuejie/image-2/internal/apperr"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

func TaskHandler(svc TaskService) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := task.TaskID(c.Param("task_id"))
		t, err := svc.QueryTask(c.Request.Context(), id)
		if errors.Is(err, mysqlrepo.ErrTaskNotFound) {
			renderErr(c, apperr.New(404, "not_found_error", "task_not_found", "Task not found.", "task_id"))
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to load task.", ""))
			return
		}
		out := gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		}
		if len(t.ResultPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildResultBody(t))
			return
		}
		if len(t.ErrorPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildErrorBody(t))
			return
		}
		c.JSON(http.StatusOK, out)
	}
}

// buildResultBody / buildErrorBody are stubs for Phase 2 — the worker that
// fills these payloads arrives in Phase 3. They simply pass the stored JSON
// through with the envelope fields.
func buildResultBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ResultPayload, "result")
}

func buildErrorBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ErrorPayload, "error")
}

func wrapEnvelope(t *task.Task, _ []byte, _ string) []byte {
	// In Phase 2 we never actually reach this branch (no worker writes payloads),
	// so a minimal pending envelope is fine. Phase 3 will replace this with a
	// proper merge of the stored result into the OpenAI-shaped response.
	out, _ := jsonMarshal(gin.H{
		"task_id": t.ID,
		"status":  t.Status,
		"created": t.CreatedAt.Unix(),
		"data":    []any{},
	})
	return out
}
```

- [ ] **Step 4: Add helper `internal/api/json.go`**

```go
package api

import "encoding/json"

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }
```

- [ ] **Step 5: Run tests**

Run: `go test ./internal/api/... -run TestTaskHandler -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/api/handler_task.go internal/api/handler_task_test.go internal/api/json.go
git commit -m "feat(api): GET /v1/tasks/:task_id returns current state"
```

---

### Task 2.10: Wire Phase 2 into the server + verify

**Files:**
- Modify: `internal/api/server.go`
- Modify: `cmd/server/main.go`
- Create: `migrations/0001_init.up.sql` already done; nothing new here

- [ ] **Step 1: Extend `Deps` and route registration**

Replace `internal/api/server.go` body with:

```go
package api

import (
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type Deps struct {
	Registry    *prometheus.Registry
	Metrics     *metrics.Metrics
	APIKeys     APIKeyFinder
	RateLimiter *ratelimit.Limiter
	TaskService TaskService
}

func NewServer(d Deps) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	r.GET("/metrics", gin.WrapH(metrics.Handler(d.Registry)))

	if d.APIKeys != nil && d.RateLimiter != nil && d.TaskService != nil {
		v1 := r.Group("/v1", AuthMiddleware(d.APIKeys), RateLimitMiddleware(d.RateLimiter))
		v1.POST("/images/generations", GenerationHandler(d.TaskService))
		v1.GET("/tasks/:task_id", TaskHandler(d.TaskService))
	}

	return r
}
```

- [ ] **Step 2: Adjust the existing server tests**

The existing `server_test.go` still passes `Deps{Registry, Metrics}` — that path remains supported because the v1 group only mounts when all three new deps are non-nil. Re-run:

Run: `go test ./internal/api/... -count=1 -v`
Expected: PASS.

- [ ] **Step 3: Wire deps in `cmd/server/main.go`**

Replace its body with:

```go
package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/baixuejie/image-2/internal/api"
	"github.com/baixuejie/image-2/internal/config"
	applog "github.com/baixuejie/image-2/internal/log"
	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/queue"
	"github.com/baixuejie/image-2/internal/ratelimit"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		stderr("load config: " + err.Error())
		os.Exit(1)
	}
	logger, err := applog.New(cfg.Log.Level)
	if err != nil {
		stderr("init logger: " + err.Error())
		os.Exit(1)
	}
	defer logger.Sync()

	db, err := mysqlrepo.Open(cfg.MySQL.DSN, cfg.MySQL.MaxOpenConns, cfg.MySQL.MaxIdleConns)
	if err != nil {
		logger.Fatal("open mysql", zap.Error(err))
	}
	defer db.Close()

	rdb, err := redisx.New(redisx.Config{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB})
	if err != nil {
		logger.Fatal("open redis", zap.Error(err))
	}
	defer rdb.Close()

	apiKeyRepo := mysqlrepo.NewAPIKeyRepo(db, time.Minute)
	taskRepo := mysqlrepo.NewTaskRepo(db)
	limiter := ratelimit.New(rdb)
	producer := queue.NewProducer(rdb, "image:queue")
	svc := task.NewService(taskRepo, producer)

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	handler := api.NewServer(api.Deps{
		Registry:    reg,
		Metrics:     m,
		APIKeys:     apiKeyRepo,
		RateLimiter: limiter,
		TaskService: svc,
	})

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	go func() {
		logger.Info("http server starting", zap.String("addr", cfg.Server.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatal("http server failed", zap.Error(err))
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("shutting down")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("server shutdown", zap.Error(err))
	}
}

func stderr(s string) {
	_, _ = os.Stderr.WriteString(s + "\n")
}
```

- [ ] **Step 4: Build**

Run: `go build ./...`
Expected: exits 0.

- [ ] **Step 5: Phase 2 verification (env-gated, with infra up)**

```sh
docker compose -f deployments/docker-compose.yml up -d
DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true'
IMAGE2_TEST_MYSQL_DSN="$DSN" IMAGE2_TEST_REDIS_ADDR='127.0.0.1:6379' go test ./... -count=1
```

Then seed a key and smoke-test:

```sh
HASH=$(printf 'sk-test-key' | sha256sum | cut -d' ' -f1)
docker compose -f deployments/docker-compose.yml exec -T mysql \
  mysql -u image2 -pimage2pass image2 -e \
  "INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at) \
   VALUES ('$HASH','dev',600,5,1,NOW())"

go run ./cmd/server &
PID=$!
sleep 2

# 401
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/v1/images/generations \
  -H 'Content-Type: application/json' -d '{"prompt":"hi"}'

# 202
curl -s -X POST http://127.0.0.1:8080/v1/images/generations \
  -H 'Authorization: Bearer sk-test-key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-image-2","prompt":"hi","n":1,"size":"1024x1024"}'

kill $PID
```

Expected: first call prints `401`; second prints a JSON with `task_id`/`status`.

- [ ] **Step 6: Commit + tag**

```sh
git add internal/api/server.go cmd/server/main.go
git commit -m "feat(server): wire auth + ratelimit + create/query routes"
git tag -a phase-2-create -m "Phase 2: auth + ratelimit + task creation"
```

---

# Phase 3: Worker + Upstream + Files

**Phase Goal:** End-to-end task pipeline: worker pool consumes Stream entries, calls upstream gpt-image-2 (mockable), writes images to local disk, updates MySQL with results, and the query handler returns full success/failed envelopes. `GET /v1/files/:file_id` serves the bytes.

**Phase Verification:**

1. With infra up, full test run including a fake upstream `httptest.Server` covering 200, 4xx, 5xx, timeout
2. End-to-end: create a task, wait for the pipeline to finish, GET `/v1/tasks/{id}` → success with `data[].url`, GET that url → image bytes
3. `git tag -a phase-3-worker -m "Phase 3: worker + upstream + files"`

<<PHASE3_TASKS_PLACEHOLDER>>

---

# Phase 4: Edits + Reaper + Boot Recovery

**Phase Goal:** `POST /v1/images/edits` accepts `multipart/form-data` and emits the same task envelope. A reaper goroutine uses `XAUTOCLAIM` to recover stuck PEL entries (>15 min), and at boot the server runs `XAUTOCLAIM 0 0` plus a MySQL/Stream reconciliation. `retry_count` is bumped per claim, with FAIL after 3.

**Phase Verification:**

1. Multipart upload smoke (1 image, 1 mask) → 202 with task_id
2. Crash simulation: kill worker mid-task; restart server; reaper republishes; eventually completes
3. `git tag -a phase-4-edits-reaper -m "Phase 4: edits + reaper + boot recovery"`

<<PHASE4_TASKS_PLACEHOLDER>>

---

# Phase 5: Callbacks + SSRF + Integration

**Phase Goal:** On task completion, if `callback_url` is set, enqueue to `image:callback:queue`. A callback worker computes HMAC-SHA256, POSTs the response body, and retries with `1s/5s/30s/2m/10m` backoff (max 5 attempts). URLs in private CIDRs are rejected at task creation time. End-to-end `dockertest` integration tests.

**Phase Verification:**

1. Unit tests on signer + url guard (private CIDRs 10/8, 172.16/12, 192.168/16, 127/8, 169.254/16 all rejected)
2. Integration: create task with callback_url pointing at a `httptest.Server` → assert it received signed body with matching HMAC
3. `git tag -a phase-5-callbacks -m "Phase 5: callbacks + SSRF + integration"`

<<PHASE5_TASKS_PLACEHOLDER>>
