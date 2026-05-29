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

### Task 3.1: Task repo state transitions

**Files:**
- Modify: `internal/storage/mysql/task_repo.go`
- Modify: `internal/storage/mysql/task_repo_test.go`

- [ ] **Step 1: Append the failing test to `task_repo_test.go`**

```go
func TestTaskRepo_StateTransitions(t *testing.T) {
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

	if _, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES ('h-state-test','t',60,5,1,NOW()) ON DUPLICATE KEY UPDATE name=VALUES(name)`,
	); err != nil {
		t.Fatalf("seed key: %v", err)
	}
	var apiKeyID int64
	if err := db.QueryRow(`SELECT id FROM api_keys WHERE key_hash='h-state-test'`).Scan(&apiKeyID); err != nil {
		t.Fatalf("read seed key id: %v", err)
	}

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

	startedAt := time.Now().Truncate(time.Second)
	if err := repo.UpdateRunning(context.Background(), id, startedAt); err != nil {
		t.Fatalf("running: %v", err)
	}
	var status string
	var startedScan sql.NullTime
	if err := db.QueryRow(`SELECT status, started_at FROM image_tasks WHERE task_id=?`, id).Scan(&status, &startedScan); err != nil {
		t.Fatalf("scan running: %v", err)
	}
	if status != "running" || !startedScan.Valid {
		t.Fatalf("running mismatch: status=%s started=%v", status, startedScan)
	}

	result := []byte(`{"created":1,"data":[{"url":"https://x/v1/files/img_y"}]}`)
	finishedAt := startedAt.Add(2 * time.Second)
	if err := repo.UpdateSuccess(context.Background(), id, result, finishedAt); err != nil {
		t.Fatalf("success: %v", err)
	}
	var resPayload sql.RawBytes
	var finishedScan sql.NullTime
	if err := db.QueryRow(`SELECT status, result_payload, finished_at FROM image_tasks WHERE task_id=?`, id).Scan(&status, &resPayload, &finishedScan); err != nil {
		t.Fatalf("scan success: %v", err)
	}
	if status != "success" || string(resPayload) == "" || !finishedScan.Valid {
		t.Fatalf("success mismatch: status=%s payload=%s finished=%v", status, resPayload, finishedScan)
	}

	if err := repo.UpdateFailed(context.Background(), task.TaskID("img_missing"), []byte("{}"), finishedAt); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("expected ErrTaskNotFound, got %v", err)
	}
}
```

The test imports `database/sql`; ensure the existing file's imports include it (the existing test already imports `errors`, `os`, `testing`, `time`, `encoding/json`, `context`, and `task`). Add `"database/sql"` to the import block.

- [ ] **Step 2: Run to verify red**

Run: `IMAGE2_TEST_MYSQL_DSN=$DSN go test ./internal/storage/mysql/... -run TestTaskRepo_StateTransitions`
Expected: FAIL — `UpdateRunning` / `UpdateSuccess` / `UpdateFailed` undefined.

- [ ] **Step 3: Replace `internal/storage/mysql/task_repo.go` body with**

```go
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrTaskNotFound = fmt.Errorf("mysql: %w", task.ErrNotFound)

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
		t                      task.Task
		idStr, status, typeStr string
		result, errPayload     sql.RawBytes
		startedAt, finishedAt  sql.NullTime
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
	t.Type = task.TaskType(typeStr)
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

const (
	updateRunningSQL = `UPDATE image_tasks
		SET status = 'running', started_at = ?
		WHERE task_id = ?`
	updateSuccessSQL = `UPDATE image_tasks
		SET status = 'success', result_payload = ?, finished_at = ?
		WHERE task_id = ?`
	updateFailedSQL = `UPDATE image_tasks
		SET status = 'failed', error_payload = ?, finished_at = ?
		WHERE task_id = ?`
)

func (r *TaskRepo) UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error {
	res, err := r.db.ExecContext(ctx, updateRunningSQL, startedAt, string(id))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

func (r *TaskRepo) UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error {
	res, err := r.db.ExecContext(ctx, updateSuccessSQL, resultJSON, finishedAt, string(id))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

func (r *TaskRepo) UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error {
	res, err := r.db.ExecContext(ctx, updateFailedSQL, errorJSON, finishedAt, string(id))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}
```

- [ ] **Step 4: Run tests**

Run: `IMAGE2_TEST_MYSQL_DSN=$DSN go test ./internal/storage/mysql/... -count=1 -v`
Expected: PASS (skips when DSN unset).

- [ ] **Step 5: Commit**

```sh
git add internal/storage/mysql/task_repo.go internal/storage/mysql/task_repo_test.go
git commit -m "feat(mysql): task state transition methods (running/success/failed)"
```

---

### Task 3.2: File repo + ErrFileNotFound sentinel

**Files:**
- Modify: `internal/task/model.go`
- Create: `internal/storage/mysql/file_repo.go`
- Create: `internal/storage/mysql/file_repo_test.go`

- [ ] **Step 1: Add the domain-level sentinel to `internal/task/model.go`**

Append to the `var (...)` block (or as a sibling `var` declaration after `ErrNotFound`):

```go
var ErrFileNotFound = errors.New("file not found")
```

- [ ] **Step 2: Write the failing test `internal/storage/mysql/file_repo_test.go`**

```go
package mysql

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

func TestFileRepo_InsertAndGet(t *testing.T) {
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

	repo := NewFileRepo(db)
	id := task.NewFileID()
	taskID := task.NewTaskID()
	f := &File{
		FileID:      id,
		TaskID:      taskID,
		IndexInTask: 0,
		LocalPath:   "/data/images/2026/05/29/" + string(id) + ".png",
		MimeType:    "image/png",
		SizeBytes:   1234,
		CreatedAt:   time.Now(),
	}
	if err := repo.Insert(context.Background(), f); err != nil {
		t.Fatalf("insert: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM image_files WHERE file_id = ?`, string(id)) })

	got, err := repo.GetByID(context.Background(), id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.FileID != id || got.TaskID != taskID || got.LocalPath != f.LocalPath ||
		got.MimeType != "image/png" || got.SizeBytes != 1234 {
		t.Errorf("mismatch: %+v", got)
	}

	if _, err := repo.GetByID(context.Background(), task.FileID("img_missing_file")); !errors.Is(err, ErrFileNotFound) {
		t.Errorf("err = %v want ErrFileNotFound", err)
	}
	if _, err := repo.GetByID(context.Background(), task.FileID("img_missing_file")); !errors.Is(err, task.ErrFileNotFound) {
		t.Errorf("sentinel must wrap task.ErrFileNotFound, got %v", err)
	}
}
```

- [ ] **Step 3: Run to verify red**

Run: `IMAGE2_TEST_MYSQL_DSN=$DSN go test ./internal/storage/mysql/... -run TestFileRepo`
Expected: FAIL — `FileRepo` / `File` / `ErrFileNotFound` undefined.

- [ ] **Step 4: Implement `internal/storage/mysql/file_repo.go`**

```go
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrFileNotFound = fmt.Errorf("mysql: %w", task.ErrFileNotFound)

type File struct {
	FileID      task.FileID
	TaskID      task.TaskID
	IndexInTask int
	LocalPath   string
	MimeType    string
	SizeBytes   int64
	CreatedAt   time.Time
}

type FileRepo struct {
	db *sql.DB
}

func NewFileRepo(db *sql.DB) *FileRepo { return &FileRepo{db: db} }

const insertFileSQL = `
INSERT INTO image_files
  (file_id, task_id, index_in_task, local_path, mime_type, size_bytes, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?)`

func (r *FileRepo) Insert(ctx context.Context, f *File) error {
	_, err := r.db.ExecContext(ctx, insertFileSQL,
		string(f.FileID), string(f.TaskID), f.IndexInTask,
		f.LocalPath, f.MimeType, f.SizeBytes, f.CreatedAt,
	)
	return err
}

const selectFileSQL = `
SELECT file_id, task_id, index_in_task, local_path, mime_type, size_bytes, created_at
FROM image_files WHERE file_id = ?`

func (r *FileRepo) GetByID(ctx context.Context, id task.FileID) (*File, error) {
	var (
		f                          File
		fileID, taskID             string
		indexInTask                int
		localPath, mimeType        string
		sizeBytes                  int64
		createdAt                  time.Time
	)
	err := r.db.QueryRowContext(ctx, selectFileSQL, string(id)).Scan(
		&fileID, &taskID, &indexInTask, &localPath, &mimeType, &sizeBytes, &createdAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrFileNotFound
	}
	if err != nil {
		return nil, err
	}
	f.FileID = task.FileID(fileID)
	f.TaskID = task.TaskID(taskID)
	f.IndexInTask = indexInTask
	f.LocalPath = localPath
	f.MimeType = mimeType
	f.SizeBytes = sizeBytes
	f.CreatedAt = createdAt
	return &f, nil
}
```

- [ ] **Step 5: Run tests**

Run: `IMAGE2_TEST_MYSQL_DSN=$DSN go test ./internal/storage/mysql/... -count=1 -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/task/model.go internal/storage/mysql/file_repo.go internal/storage/mysql/file_repo_test.go
git commit -m "feat(mysql): file repo + task.ErrFileNotFound sentinel"
```

---

### Task 3.3: Local file store

**Files:**
- Create: `internal/storage/localfile/store.go`
- Create: `internal/storage/localfile/store_test.go`

- [ ] **Step 1: Write the failing test**

```go
package localfile

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
)

func TestStore_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	id := task.FileID("img_xyz")
	content := []byte("PNGDATA-binary-bytes")
	path, size, err := s.Save(context.Background(), id, "png", bytes.NewReader(content))
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if size != int64(len(content)) {
		t.Errorf("size = %d want %d", size, len(content))
	}
	if !strings.HasPrefix(path, dir) {
		t.Errorf("path %q must be under base %q", path, dir)
	}
	if !strings.HasSuffix(path, string(os.PathSeparator)+string(id)+".png") {
		t.Errorf("path %q must end with file_id.ext", path)
	}

	rc, err := s.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("content mismatch: %q", got)
	}
}

func TestStore_OpenRejectsTraversal(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)

	// Place a sibling file outside the base dir.
	outside := filepath.Join(filepath.Dir(dir), "outside.txt")
	if err := os.WriteFile(outside, []byte("nope"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	defer os.Remove(outside)

	traversal := filepath.Join(dir, "..", "outside.txt")
	if _, err := s.Open(traversal); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("err = %v want ErrInvalidPath", err)
	}
}

func TestStore_OpenRejectsAbsoluteOutside(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	if _, err := s.Open("/etc/passwd"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("err = %v want ErrInvalidPath", err)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/storage/localfile/...`
Expected: FAIL — package missing.

- [ ] **Step 3: Implement `internal/storage/localfile/store.go`**

```go
package localfile

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrInvalidPath = errors.New("localfile: path escapes base directory")

type Store struct {
	baseDir string
	now     func() time.Time
}

func New(baseDir string) *Store {
	return &Store{baseDir: baseDir, now: func() time.Time { return time.Now().UTC() }}
}

func (s *Store) Save(ctx context.Context, fileID task.FileID, ext string, content io.Reader) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	t := s.now()
	dir := filepath.Join(s.baseDir,
		fmt.Sprintf("%04d", t.Year()),
		fmt.Sprintf("%02d", int(t.Month())),
		fmt.Sprintf("%02d", t.Day()),
	)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", 0, fmt.Errorf("mkdir: %w", err)
	}
	path := filepath.Join(dir, string(fileID)+"."+strings.TrimPrefix(ext, "."))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", 0, fmt.Errorf("open: %w", err)
	}
	defer f.Close()
	n, err := io.Copy(f, content)
	if err != nil {
		return "", 0, fmt.Errorf("write: %w", err)
	}
	return path, n, nil
}

func (s *Store) Open(path string) (io.ReadCloser, error) {
	cleaned := filepath.Clean(path)
	base := filepath.Clean(s.baseDir)
	rel, err := filepath.Rel(base, cleaned)
	if err != nil {
		return nil, ErrInvalidPath
	}
	if rel == "." || strings.HasPrefix(rel, "..") || strings.Contains(rel, ".."+string(os.PathSeparator)) {
		return nil, ErrInvalidPath
	}
	if filepath.IsAbs(rel) {
		return nil, ErrInvalidPath
	}
	f, err := os.Open(cleaned)
	if err != nil {
		return nil, err
	}
	return f, nil
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/storage/localfile/... -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/storage/localfile/store.go internal/storage/localfile/store_test.go
git commit -m "feat(localfile): date-partitioned file store with traversal guard"
```

---

### Task 3.4: Upstream client

**Files:**
- Create: `internal/upstream/client.go`
- Create: `internal/upstream/client_test.go`

- [ ] **Step 1: Write the failing test**

```go
package upstream

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestClient_Generate_OK(t *testing.T) {
	want := []byte("PNGBYTES-1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer up-key" {
			t.Errorf("missing auth header, got %q", r.Header.Get("Authorization"))
		}
		var body GenerateRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Prompt != "hi" || body.N != 1 {
			t.Errorf("unexpected body: %+v", body)
		}
		resp := map[string]any{
			"created": 1748428800,
			"data": []map[string]string{
				{"b64_json": base64.StdEncoding.EncodeToString(want)},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	c := New(srv.URL, "up-key", 5*time.Second)
	got, err := c.Generate(context.Background(), GenerateRequest{
		Model: "gpt-image-2", Prompt: "hi", N: 1, Size: "1024x1024",
	})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if got.Created != 1748428800 || len(got.Images) != 1 || string(got.Images[0]) != string(want) {
		t.Fatalf("unexpected: %+v", got)
	}
}

func TestClient_Generate_4xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad"}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k", time.Second)
	_, err := c.Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if !errors.Is(err, Err4xx) {
		t.Fatalf("err = %v want Err4xx", err)
	}
	var he *HTTPError
	if !errors.As(err, &he) || he.StatusCode != 400 {
		t.Fatalf("expected HTTPError 400, got %v", err)
	}
}

func TestClient_Generate_5xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	c := New(srv.URL, "k", time.Second)
	_, err := c.Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if !errors.Is(err, Err5xx) {
		t.Fatalf("err = %v want Err5xx", err)
	}
}

func TestClient_Generate_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "k", 100*time.Millisecond)
	_, err := c.Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("err = %v want ErrTimeout", err)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/upstream/...`
Expected: FAIL — package missing.

- [ ] **Step 3: Implement `internal/upstream/client.go`**

```go
package upstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

var (
	Err4xx     = errors.New("upstream: 4xx response")
	Err5xx     = errors.New("upstream: 5xx response")
	ErrTimeout = errors.New("upstream: timeout")
)

type HTTPError struct {
	StatusCode int
	Body       []byte
	Wrapped    error
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("upstream http %d: %s", e.StatusCode, truncate(e.Body))
}

func (e *HTTPError) Unwrap() error { return e.Wrapped }

func truncate(b []byte) string {
	if len(b) > 200 {
		return string(b[:200]) + "..."
	}
	return string(b)
}

type Client struct {
	baseURL string
	apiKey  string
	hc      *http.Client
}

func New(baseURL, apiKey string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		hc:      &http.Client{Timeout: timeout},
	}
}

type GenerateRequest struct {
	Model        string `json:"model"`
	Prompt       string `json:"prompt"`
	N            int    `json:"n"`
	Size         string `json:"size,omitempty"`
	Quality      string `json:"quality,omitempty"`
	Background   string `json:"background,omitempty"`
	OutputFormat string `json:"output_format,omitempty"`
}

type GenerateResponse struct {
	Created int64
	Images  [][]byte
}

type wireResponse struct {
	Created int64 `json:"created"`
	Data    []struct {
		B64JSON string `json:"b64_json"`
	} `json:"data"`
}

func (c *Client) Generate(ctx context.Context, req GenerateRequest) (*GenerateResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	endpoint, err := url.JoinPath(c.baseURL, "/v1/images/generations")
	if err != nil {
		return nil, fmt.Errorf("join url: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.hc.Do(httpReq)
	if err != nil {
		if isTimeout(err) {
			return nil, fmt.Errorf("%w: %s", ErrTimeout, err.Error())
		}
		return nil, fmt.Errorf("upstream do: %w", err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return decode(raw, resp.StatusCode)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: raw, Wrapped: Err4xx}
	default:
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: raw, Wrapped: Err5xx}
	}
}

func decode(raw []byte, status int) (*GenerateResponse, error) {
	var wire wireResponse
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, &HTTPError{StatusCode: status, Body: raw, Wrapped: fmt.Errorf("decode upstream: %w", err)}
	}
	out := &GenerateResponse{Created: wire.Created}
	for i, item := range wire.Data {
		decoded, err := base64.StdEncoding.DecodeString(item.B64JSON)
		if err != nil {
			return nil, fmt.Errorf("decode b64 #%d: %w", i, err)
		}
		out.Images = append(out.Images, decoded)
	}
	return out, nil
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	type timeoutErr interface{ Timeout() bool }
	var te timeoutErr
	if errors.As(err, &te) && te.Timeout() {
		return true
	}
	return false
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/upstream/... -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/upstream/client.go internal/upstream/client_test.go
git commit -m "feat(upstream): gpt-image-2 client with typed 4xx/5xx/timeout errors"
```

---

### Task 3.5: Processor

**Files:**
- Create: `internal/worker/processor.go`
- Create: `internal/worker/processor_test.go`

- [ ] **Step 1: Write the failing test**

```go
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type fakeTaskRepo struct {
	get      *task.Task
	getErr   error
	running  task.TaskID
	success  task.TaskID
	failed   task.TaskID
	resultJS []byte
	errorJS  []byte
}

func (f *fakeTaskRepo) GetByID(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return f.get, f.getErr
}
func (f *fakeTaskRepo) UpdateRunning(_ context.Context, id task.TaskID, _ time.Time) error {
	f.running = id
	return nil
}
func (f *fakeTaskRepo) UpdateSuccess(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.success = id
	f.resultJS = body
	return nil
}
func (f *fakeTaskRepo) UpdateFailed(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.failed = id
	f.errorJS = body
	return nil
}

type fakeFileRepo struct {
	inserted []*mysqlrepo.File
}

func (f *fakeFileRepo) Insert(_ context.Context, file *mysqlrepo.File) error {
	f.inserted = append(f.inserted, file)
	return nil
}

type fakeStore struct {
	saved [][]byte
}

func (s *fakeStore) Save(_ context.Context, id task.FileID, ext string, content io.Reader) (string, int64, error) {
	body, _ := io.ReadAll(content)
	s.saved = append(s.saved, body)
	return "/data/images/2026/05/29/" + string(id) + "." + ext, int64(len(body)), nil
}

type fakeUpstream struct {
	resp     *upstream.GenerateResponse
	err      error
	errSeq   []error
	calls    int
}

func (u *fakeUpstream) Generate(_ context.Context, _ upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	u.calls++
	if len(u.errSeq) > 0 {
		e := u.errSeq[0]
		u.errSeq = u.errSeq[1:]
		if e != nil {
			return nil, e
		}
	} else if u.err != nil {
		return nil, u.err
	}
	return u.resp, nil
}

type fakeClock struct {
	now    time.Time
	slept  []time.Duration
}

func (c *fakeClock) Now() time.Time { return c.now }
func (c *fakeClock) Sleep(d time.Duration) {
	c.slept = append(c.slept, d)
	c.now = c.now.Add(d)
}

func newProcessor(t *testing.T, tr *fakeTaskRepo, fr *fakeFileRepo, st *fakeStore, up *fakeUpstream, clk *fakeClock) *Processor {
	t.Helper()
	return &Processor{
		Tasks:         tr,
		Files:         fr,
		Store:         st,
		Upstream:      up,
		Clock:         clk,
		FileURLPrefix: "https://h/v1/files",
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

func TestProcessor_Success(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 2, "size": "1024x1024"})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 42, Images: [][]byte{
		bytes.Repeat([]byte{0x01}, 8),
		bytes.Repeat([]byte{0x02}, 16),
	}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if tr.running != tk.ID || tr.success != tk.ID {
		t.Fatalf("transitions missing: running=%q success=%q", tr.running, tr.success)
	}
	if len(fr.inserted) != 2 || len(st.saved) != 2 {
		t.Fatalf("expected 2 files, got files=%d saves=%d", len(fr.inserted), len(st.saved))
	}
	if !strings.Contains(string(tr.resultJS), `"created":42`) ||
		!strings.Contains(string(tr.resultJS), `"https://h/v1/files/`) {
		t.Fatalf("result payload missing fields: %s", tr.resultJS)
	}
}

func TestProcessor_4xxNoRetry(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{err: wrap4xx()}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process should swallow 4xx: %v", err)
	}
	if up.calls != 1 {
		t.Errorf("must not retry 4xx, calls=%d", up.calls)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed, got %+v", tr)
	}
	if !strings.Contains(string(tr.errorJS), `"upstream_error"`) {
		t.Fatalf("error payload: %s", tr.errorJS)
	}
}

func TestProcessor_5xxRetriesThenFails(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{errSeq: []error{wrap5xx(), wrap5xx(), wrap5xx()}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if up.calls != 3 {
		t.Errorf("expected 1 attempt + 2 retries, got %d", up.calls)
	}
	if len(clk.slept) != 2 || clk.slept[0] != 5*time.Second || clk.slept[1] != 30*time.Second {
		t.Errorf("backoff sequence: %v", clk.slept)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed")
	}
}

func TestProcessor_GetByIDError(t *testing.T) {
	tr := &fakeTaskRepo{getErr: errors.New("db down")}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, &fakeUpstream{}, clk)
	if err := p.Process(context.Background(), "img_x"); err == nil {
		t.Fatal("expected error from GetByID")
	}
}

func wrap4xx() error {
	return &upstream.HTTPError{StatusCode: 400, Body: []byte("bad"), Wrapped: upstream.Err4xx}
}

func wrap5xx() error {
	return &upstream.HTTPError{StatusCode: 502, Body: []byte("oops"), Wrapped: upstream.Err5xx}
}
```

Note: the test references the exported `Wrapped` field on `*upstream.HTTPError` defined in Task 3.4 — `errors.Is` then unwraps to `Err4xx` / `Err5xx` as expected.

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/worker/...`
Expected: FAIL — `Processor` undefined.

- [ ] **Step 3: Implement `internal/worker/processor.go`**

```go
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type taskRepo interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
	UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error
	UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error
	UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error
}

type fileRepo interface {
	Insert(ctx context.Context, f *mysqlrepo.File) error
}

type localStore interface {
	Save(ctx context.Context, fileID task.FileID, ext string, content io.Reader) (string, int64, error)
}

type upstreamClient interface {
	Generate(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error)
}

type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realClock struct{}

func (realClock) Now() time.Time        { return time.Now() }
func (realClock) Sleep(d time.Duration) { time.Sleep(d) }

type Processor struct {
	Tasks         taskRepo
	Files         fileRepo
	Store         localStore
	Upstream      upstreamClient
	Clock         Clock
	FileURLPrefix string
	MaxRetries    int
	Backoffs      []time.Duration
}

func NewProcessor(tasks taskRepo, files fileRepo, store localStore, up upstreamClient, fileURLPrefix string) *Processor {
	return &Processor{
		Tasks:         tasks,
		Files:         files,
		Store:         store,
		Upstream:      up,
		Clock:         realClock{},
		FileURLPrefix: fileURLPrefix,
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

func (p *Processor) Process(ctx context.Context, id task.TaskID) error {
	t, err := p.Tasks.GetByID(ctx, id)
	if err != nil {
		return fmt.Errorf("get task: %w", err)
	}
	if err := p.Tasks.UpdateRunning(ctx, t.ID, p.Clock.Now()); err != nil {
		return fmt.Errorf("mark running: %w", err)
	}

	var req upstream.GenerateRequest
	if err := json.Unmarshal(t.RequestPayload, &req); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if req.N == 0 {
		req.N = 1
	}

	resp, err := p.callWithRetry(ctx, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}

	data := make([]map[string]any, 0, len(resp.Images))
	for i, img := range resp.Images {
		fid := task.NewFileID()
		ext := pickExt(req.OutputFormat)
		path, size, err := p.Store.Save(ctx, fid, ext, bytesReader(img))
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to persist image: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		if err := p.Files.Insert(ctx, &mysqlrepo.File{
			FileID:      fid,
			TaskID:      t.ID,
			IndexInTask: i,
			LocalPath:   path,
			MimeType:    mimeFor(ext),
			SizeBytes:   size,
			CreatedAt:   p.Clock.Now(),
		}); err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to record file: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		data = append(data, map[string]any{"url": p.FileURLPrefix + "/" + string(fid)})
	}

	resultJSON, _ := json.Marshal(map[string]any{
		"created": resp.Created,
		"data":    data,
	})
	return p.Tasks.UpdateSuccess(ctx, t.ID, resultJSON, p.Clock.Now())
}

func (p *Processor) callWithRetry(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		resp, err := p.Upstream.Generate(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func buildErrorPayload(err error) []byte {
	typeStr := "server_error"
	code := "upstream_error"
	if errors.Is(err, upstream.Err4xx) {
		typeStr = "invalid_request_error"
	}
	if errors.Is(err, upstream.ErrTimeout) {
		code = "upstream_timeout"
	}
	body, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"type":    typeStr,
			"code":    code,
			"message": err.Error(),
		},
	})
	return body
}

func pickExt(out string) string {
	switch out {
	case "jpeg", "jpg":
		return "jpg"
	case "webp":
		return "webp"
	default:
		return "png"
	}
}

func mimeFor(ext string) string {
	switch ext {
	case "jpg":
		return "image/jpeg"
	case "webp":
		return "image/webp"
	default:
		return "image/png"
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
```

- [ ] **Step 4: Add `bytesReader` helper `internal/worker/io.go`**

```go
package worker

import (
	"bytes"
	"io"
)

func bytesReader(b []byte) io.Reader { return bytes.NewReader(b) }
```

- [ ] **Step 5: Run tests**

Run: `go test ./internal/worker/... -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/upstream/client.go internal/worker/processor.go internal/worker/processor_test.go internal/worker/io.go
git commit -m "feat(worker): processor with in-memory retry and result/error envelopes"
```

---

### Task 3.6: Consumer + worker pool

**Files:**
- Create: `internal/queue/consumer.go`
- Create: `internal/queue/consumer_test.go`
- Create: `internal/worker/pool.go`
- Create: `internal/worker/pool_test.go`

- [ ] **Step 1: Write failing consumer test `internal/queue/consumer_test.go`**

```go
package queue

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestConsumer_RunDeliversAndAcks(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	c := NewConsumer(rdb, "image:queue", "workers")

	if err := c.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	// Calling EnsureGroup twice must be safe (BUSYGROUP swallowed).
	if err := c.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("ensure group again: %v", err)
	}

	if _, err := rdb.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "image:queue",
		Values: map[string]any{"task_id": "img_xyz"},
	}).Result(); err != nil {
		t.Fatalf("xadd: %v", err)
	}

	var (
		mu       sync.Mutex
		received []string
	)
	handler := func(_ context.Context, taskID string) error {
		mu.Lock()
		received = append(received, taskID)
		mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = c.Run(ctx, "worker-0", handler)
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		got := append([]string(nil), received...)
		mu.Unlock()
		if len(got) == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("did not receive entry, got=%v", got)
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	<-done

	pending, err := rdb.XPending(context.Background(), "image:queue", "workers").Result()
	if err != nil {
		t.Fatalf("xpending: %v", err)
	}
	if pending.Count != 0 {
		t.Errorf("PEL should be empty, got count=%d", pending.Count)
	}
}
```

- [ ] **Step 2: Implement `internal/queue/consumer.go`**

```go
package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Consumer struct {
	rdb    *redis.Client
	stream string
	group  string
}

func NewConsumer(rdb *redis.Client, stream, group string) *Consumer {
	return &Consumer{rdb: rdb, stream: stream, group: group}
}

type Handler func(ctx context.Context, taskID string) error

func (c *Consumer) EnsureGroup(ctx context.Context) error {
	if err := c.rdb.XGroupCreateMkStream(ctx, c.stream, c.group, "$").Err(); err != nil {
		if strings.Contains(err.Error(), "BUSYGROUP") {
			return nil
		}
		return err
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context, consumerName string, handler Handler) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: consumerName,
			Streams:  []string{c.stream, ">"},
			Count:    1,
			Block:    5 * time.Second,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			// Avoid hot-spinning on persistent errors.
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		for _, st := range streams {
			for _, msg := range st.Messages {
				taskID, _ := msg.Values["task_id"].(string)
				_ = handler(ctx, taskID)
				// Spec 6.3: in-memory retry already happened inside handler;
				// always XACK so the entry leaves the PEL. Reaper handles
				// crash-recovery via XAUTOCLAIM in Phase 4.
				_ = c.rdb.XAck(ctx, c.stream, c.group, msg.ID).Err()
			}
		}
	}
}
```

- [ ] **Step 3: Write failing pool test `internal/worker/pool_test.go`**

```go
package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubConsumer struct {
	calls atomic.Int32
	taskID string
}

func (s *stubConsumer) EnsureGroup(_ context.Context) error { return nil }
func (s *stubConsumer) Run(ctx context.Context, name string, handler func(ctx context.Context, taskID string) error) error {
	if s.calls.Add(1) == 1 {
		_ = handler(ctx, s.taskID)
	}
	<-ctx.Done()
	return nil
}

func TestPool_StartRunsAllWorkers(t *testing.T) {
	stub := &stubConsumer{taskID: "img_abc"}
	var (
		mu       sync.Mutex
		received []string
	)
	handler := func(_ context.Context, taskID string) error {
		mu.Lock()
		received = append(received, taskID)
		mu.Unlock()
		return nil
	}

	p := NewPool(3, func() Consumer { return stub }, handler)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = p.Start(ctx)
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		got := append([]string(nil), received...)
		mu.Unlock()
		if len(got) >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("no handler call, got=%v", got)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if int(stub.calls.Load()) != 3 {
		t.Errorf("expected 3 worker Run() calls, got %d", stub.calls.Load())
	}
	cancel()
	<-done
}
```

- [ ] **Step 4: Implement `internal/worker/pool.go`**

```go
package worker

import (
	"context"
	"fmt"
	"sync"
)

type Consumer interface {
	EnsureGroup(ctx context.Context) error
	Run(ctx context.Context, consumerName string, handler func(ctx context.Context, taskID string) error) error
}

type Pool struct {
	size       int
	mkConsumer func() Consumer
	handler    func(ctx context.Context, taskID string) error
}

func NewPool(size int, mkConsumer func() Consumer, handler func(ctx context.Context, taskID string) error) *Pool {
	return &Pool{size: size, mkConsumer: mkConsumer, handler: handler}
}

func (p *Pool) Start(ctx context.Context) error {
	if p.size <= 0 {
		p.size = 1
	}
	// EnsureGroup once via a fresh consumer; subsequent BUSYGROUP errors are
	// swallowed inside EnsureGroup itself.
	if err := p.mkConsumer().EnsureGroup(ctx); err != nil {
		return fmt.Errorf("ensure group: %w", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < p.size; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := p.mkConsumer()
			_ = c.Run(ctx, fmt.Sprintf("worker-%d", i), p.handler)
		}()
	}
	wg.Wait()
	return nil
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./internal/queue/... ./internal/worker/... -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```sh
git add internal/queue/consumer.go internal/queue/consumer_test.go internal/worker/pool.go internal/worker/pool_test.go
git commit -m "feat(queue,worker): consumer group + N-goroutine worker pool"
```

---

### Task 3.7: File handler

**Files:**
- Create: `internal/api/handler_file.go`
- Create: `internal/api/handler_file_test.go`

- [ ] **Step 1: Write the failing test**

```go
package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type fileRepoStub struct {
	out *mysqlrepo.File
	err error
}

func (f *fileRepoStub) GetByID(_ context.Context, _ task.FileID) (*mysqlrepo.File, error) {
	return f.out, f.err
}

type storeStub struct {
	open func(path string) (io.ReadCloser, error)
}

func (s *storeStub) Open(path string) (io.ReadCloser, error) { return s.open(path) }

func TestFileHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()
	path := filepath.Join(dir, "img.png")
	if err := os.WriteFile(path, []byte("PNGDATA"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}

	repo := &fileRepoStub{out: &mysqlrepo.File{
		FileID: "img_x", LocalPath: path, MimeType: "image/png", SizeBytes: 7, CreatedAt: time.Now(),
	}}
	store := &storeStub{open: func(p string) (io.ReadCloser, error) {
		if p != path {
			t.Errorf("path = %q want %q", p, path)
		}
		return os.Open(p)
	}}
	r := gin.New()
	r.GET("/v1/files/:file_id", FileHandler(repo, store))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_x", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if w.Body.String() != "PNGDATA" {
		t.Fatalf("body=%q", w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "image/png" {
		t.Errorf("ct=%q", ct)
	}
}

func TestFileHandler_NotFound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &fileRepoStub{err: mysqlrepo.ErrFileNotFound}
	store := &storeStub{open: func(string) (io.ReadCloser, error) { return nil, errors.New("unused") }}
	r := gin.New()
	r.GET("/v1/files/:file_id", FileHandler(repo, store))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_missing", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d", w.Code)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run TestFileHandler`
Expected: FAIL — `FileHandler` undefined.

- [ ] **Step 3: Implement `internal/api/handler_file.go`**

```go
package api

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/baixuejie/image-2/internal/apperr"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type fileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type fileOpener interface {
	Open(path string) (io.ReadCloser, error)
}

func FileHandler(repo fileFinder, store fileOpener) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := task.FileID(c.Param("file_id"))
		f, err := repo.GetByID(c.Request.Context(), id)
		if errors.Is(err, mysqlrepo.ErrFileNotFound) {
			renderErr(c, apperr.New(404, "not_found_error", "file_not_found", "File not found.", "file_id"))
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to load file.", ""))
			return
		}
		rc, err := store.Open(f.LocalPath)
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to open file.", ""))
			return
		}
		defer rc.Close()
		c.DataFromReader(http.StatusOK, f.SizeBytes, f.MimeType, rc, nil)
	}
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/api/... -run TestFileHandler -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/api/handler_file.go internal/api/handler_file_test.go
git commit -m "feat(api): GET /v1/files/:file_id streams stored bytes"
```

---

### Task 3.8: Replace stub envelope helpers

**Files:**
- Modify: `internal/api/handler_task.go`
- Modify: `internal/api/handler_task_test.go`

- [ ] **Step 1: Add the success/failed test cases to `handler_task_test.go`**

Append (no need to remove the existing pending/notfound tests):

```go
func TestTaskHandler_Success(t *testing.T) {
	gin.SetMode(gin.TestMode)
	result := []byte(`{"created":1,"data":[{"url":"https://x/v1/files/img_y"}]}`)
	svc := &queryStub{out: &task.Task{
		ID:            "img_abc",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: result,
	}}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_abc", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("json: %v body=%s", err, w.Body.String())
	}
	if got["task_id"] != "img_abc" || got["status"] != "success" {
		t.Fatalf("envelope: %+v", got)
	}
	data, _ := got["data"].([]any)
	if len(data) != 1 {
		t.Fatalf("data=%+v", got["data"])
	}
	first, _ := data[0].(map[string]any)
	if first["url"] != "https://x/v1/files/img_y" {
		t.Fatalf("data[0]=%+v", first)
	}
}

func TestTaskHandler_Failed(t *testing.T) {
	gin.SetMode(gin.TestMode)
	errBody := []byte(`{"error":{"type":"server_error","code":"upstream_timeout","message":"boom"}}`)
	svc := &queryStub{out: &task.Task{
		ID:           "img_abc",
		Status:       task.StatusFailed,
		CreatedAt:    time.Unix(1748428800, 0),
		ErrorPayload: errBody,
	}}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_abc", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("json: %v body=%s", err, w.Body.String())
	}
	if got["task_id"] != "img_abc" || got["status"] != "failed" {
		t.Fatalf("envelope: %+v", got)
	}
	errObj, _ := got["error"].(map[string]any)
	if errObj["code"] != "upstream_timeout" || errObj["type"] != "server_error" {
		t.Fatalf("error obj: %+v", errObj)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run TestTaskHandler`
Expected: FAIL — current stubs return `data: []` instead of merging the stored payload.

- [ ] **Step 3: Replace `internal/api/handler_task.go` body with**

```go
package api

import (
	"encoding/json"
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
		if len(t.ResultPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildResultBody(t))
			return
		}
		if len(t.ErrorPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildErrorBody(t))
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
	}
}

func buildResultBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ResultPayload)
}

func buildErrorBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ErrorPayload)
}

// wrapEnvelope merges the stored OpenAI-shape payload with the async envelope
// fields (task_id, status, created). Top-level fields from the envelope take
// precedence; everything else stored by the worker (data, usage, error, ...)
// is preserved verbatim. If the payload is missing or invalid, fall back to a
// minimal envelope with an empty data array.
func wrapEnvelope(t *task.Task, payload []byte) []byte {
	merged := map[string]any{}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &merged)
	}
	merged["task_id"] = t.ID
	merged["status"] = t.Status
	merged["created"] = t.CreatedAt.Unix()
	if _, ok := merged["data"]; !ok && len(t.ErrorPayload) == 0 {
		merged["data"] = []any{}
	}
	out, err := json.Marshal(merged)
	if err != nil {
		fallback, _ := jsonMarshal(gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
		return fallback
	}
	return out
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/api/... -run TestTaskHandler -v`
Expected: PASS (Pending/NotFound/Success/Failed all green).

- [ ] **Step 5: Commit**

```sh
git add internal/api/handler_task.go internal/api/handler_task_test.go
git commit -m "feat(api): merge stored payload into success/failed task envelope"
```

---

### Task 3.9: Wire Phase 3 + verify + tag

**Files:**
- Modify: `internal/api/server.go`
- Modify: `cmd/server/main.go`

- [ ] **Step 1: Extend `Deps` and register the file route**

Replace `internal/api/server.go` body with:

```go
package api

import (
	"context"
	"io"
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/ratelimit"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

// FileFinder and LocalFiles are exported aliases for the route-local
// interfaces in handler_file.go so cmd/server can plug in concrete deps.
type FileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type LocalFiles interface {
	Open(path string) (io.ReadCloser, error)
}

type Deps struct {
	Registry    *prometheus.Registry
	Metrics     *metrics.Metrics
	APIKeys     APIKeyFinder
	RateLimiter *ratelimit.Limiter
	TaskService TaskService
	Files       FileFinder
	LocalFiles  LocalFiles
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
		if d.Files != nil && d.LocalFiles != nil {
			v1.GET("/files/:file_id", FileHandler(d.Files, d.LocalFiles))
		}
	}

	return r
}
```

- [ ] **Step 2: Verify existing server tests still pass**

Run: `go test ./internal/api/... -count=1 -v`
Expected: PASS (older tests pass `Deps{Registry, Metrics}` only; new fields default to nil and the file route is gated off).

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
	"github.com/baixuejie/image-2/internal/storage/localfile"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
	"github.com/baixuejie/image-2/internal/worker"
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
	fileRepo := mysqlrepo.NewFileRepo(db)
	limiter := ratelimit.New(rdb)
	producer := queue.NewProducer(rdb, "image:queue")
	svc := task.NewService(taskRepo, producer)
	store := localfile.New(cfg.Storage.Local.BaseDir)
	upClient := upstream.New(cfg.Upstream.BaseURL, cfg.Upstream.APIKey, cfg.Worker.UpstreamTimeout)
	processor := worker.NewProcessor(taskRepo, fileRepo, store, upClient, cfg.Storage.Local.FileURLPrefix)

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	handler := api.NewServer(api.Deps{
		Registry:    reg,
		Metrics:     m,
		APIKeys:     apiKeyRepo,
		RateLimiter: limiter,
		TaskService: svc,
		Files:       fileRepo,
		LocalFiles:  store,
	})

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	poolCtx, poolCancel := context.WithCancel(context.Background())
	defer poolCancel()
	pool := worker.NewPool(cfg.Worker.PoolSize, func() worker.Consumer {
		return queue.NewConsumer(rdb, "image:queue", "workers")
	}, func(ctx context.Context, taskID string) error {
		return processor.Process(ctx, task.TaskID(taskID))
	})
	go func() {
		logger.Info("worker pool starting", zap.Int("size", cfg.Worker.PoolSize))
		if err := pool.Start(poolCtx); err != nil {
			logger.Error("worker pool exited", zap.Error(err))
		}
	}()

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

	poolCancel()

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

- [ ] **Step 4: Build + vet**

Run: `go build ./... && go vet ./...`
Expected: exits 0.

- [ ] **Step 5: Full test sweep (env-gated)**

```sh
docker compose -f deployments/docker-compose.yml up -d
DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true'
IMAGE2_TEST_MYSQL_DSN="$DSN" IMAGE2_TEST_REDIS_ADDR='127.0.0.1:6379' go test ./... -count=1
```

Without infra (cache-friendly):

Run: `go test ./... -count=1`
Expected: PASS (env-gated MySQL tests skip; everything else runs).

Live end-to-end smoke (create task → poll → fetch image) is intentionally deferred until the upstream URL is reachable from the dev environment; note this in the verification log.

- [ ] **Step 6: Commit + tag**

```sh
git add internal/api/server.go cmd/server/main.go
git commit -m "feat(server): wire worker pool + file route for Phase 3"
git tag -a phase-3-worker -m "Phase 3: worker + upstream + files"
```

---

# Phase 4: Edits + Reaper + Boot Recovery

**Phase Goal:** `POST /v1/images/edits` accepts `multipart/form-data` and emits the same task envelope. A reaper goroutine uses `XAUTOCLAIM` to recover stuck PEL entries (>15 min), and at boot the server runs `XAUTOCLAIM 0 0` plus a MySQL/Stream reconciliation. `retry_count` is bumped per claim, with FAIL after 3.

**Phase Verification:**

1. Multipart upload smoke (1 image, 1 mask) → 202 with task_id
2. Crash simulation: kill worker mid-task; restart server; reaper republishes; eventually completes
3. `git tag -a phase-4-edits-reaper -m "Phase 4: edits + reaper + boot recovery"`

### Task 4.1: Repo: `IncrementRetry` + `ListPendingOrRunningSince`

**Files:**
- Modify: `internal/storage/mysql/task_repo.go`
- Modify: `internal/storage/mysql/task_repo_test.go`

- [ ] **Step 1: Write the failing test**

Append to `internal/storage/mysql/task_repo_test.go`:

```go
func TestTaskRepo_IncrementRetryAndListPending(t *testing.T) {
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

	if _, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES ('h-retry-test','t',60,5,1,NOW()) ON DUPLICATE KEY UPDATE name=VALUES(name)`,
	); err != nil {
		t.Fatalf("seed key: %v", err)
	}
	var apiKeyID int64
	if err := db.QueryRow(`SELECT id FROM api_keys WHERE key_hash='h-retry-test'`).Scan(&apiKeyID); err != nil {
		t.Fatalf("read seed key id: %v", err)
	}

	repo := NewTaskRepo(db)
	id := task.NewTaskID()
	body, _ := json.Marshal(map[string]string{"prompt": "hi"})
	if err := repo.Insert(context.Background(), &task.Task{
		ID: id, APIKeyID: apiKeyID, Status: task.StatusPending, Type: task.TypeGeneration,
		RequestPayload: body, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM image_tasks WHERE task_id = ?`, id) })

	n1, err := repo.IncrementRetry(context.Background(), id)
	if err != nil {
		t.Fatalf("inc1: %v", err)
	}
	if n1 != 1 {
		t.Errorf("first retry = %d want 1", n1)
	}
	n2, err := repo.IncrementRetry(context.Background(), id)
	if err != nil {
		t.Fatalf("inc2: %v", err)
	}
	if n2 != 2 {
		t.Errorf("second retry = %d want 2", n2)
	}

	if _, err := repo.IncrementRetry(context.Background(), task.TaskID("img_missing_inc")); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("missing inc err = %v want ErrTaskNotFound", err)
	}

	ids, err := repo.ListPendingOrRunningSince(context.Background(), time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("list pending: %v", err)
	}
	found := false
	for _, x := range ids {
		if x == id {
			found = true
		}
	}
	if !found {
		t.Fatalf("pending list missing %s, got %v", id, ids)
	}

	// Insert a second task that we mark as success; must NOT appear in the list.
	doneID := task.NewTaskID()
	if err := repo.Insert(context.Background(), &task.Task{
		ID: doneID, APIKeyID: apiKeyID, Status: task.StatusPending, Type: task.TypeGeneration,
		RequestPayload: body, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("insert done: %v", err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM image_tasks WHERE task_id = ?`, doneID) })
	if err := repo.UpdateSuccess(context.Background(), doneID, []byte(`{}`), time.Now()); err != nil {
		t.Fatalf("update success: %v", err)
	}
	ids, err = repo.ListPendingOrRunningSince(context.Background(), time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("list pending 2: %v", err)
	}
	for _, x := range ids {
		if x == doneID {
			t.Errorf("success task should not appear in pending list: %v", ids)
		}
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `IMAGE2_TEST_MYSQL_DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true' go test ./internal/storage/mysql/... -run TestTaskRepo_IncrementRetryAndListPending -count=1`
Expected: FAIL — `IncrementRetry` and `ListPendingOrRunningSince` undefined.

Without the DSN env, the test skips; that still confirms compilation failure when methods are missing.

- [ ] **Step 3: Implement the new repo methods**

Replace the body of `internal/storage/mysql/task_repo.go` with:

```go
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrTaskNotFound = fmt.Errorf("mysql: %w", task.ErrNotFound)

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
		t                      task.Task
		idStr, status, typeStr string
		result, errPayload     sql.RawBytes
		startedAt, finishedAt  sql.NullTime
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
	t.Type = task.TaskType(typeStr)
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

const (
	updateRunningSQL = `UPDATE image_tasks
		SET status = 'running', started_at = ?
		WHERE task_id = ?`
	updateSuccessSQL = `UPDATE image_tasks
		SET status = 'success', result_payload = ?, finished_at = ?
		WHERE task_id = ?`
	updateFailedSQL = `UPDATE image_tasks
		SET status = 'failed', error_payload = ?, finished_at = ?
		WHERE task_id = ?`
	incrementRetrySQL    = `UPDATE image_tasks SET retry_count = retry_count + 1 WHERE task_id = ?`
	selectRetrySQL       = `SELECT retry_count FROM image_tasks WHERE task_id = ?`
	listPendingSinceSQL  = `SELECT task_id FROM image_tasks
		WHERE status IN ('pending','running') AND created_at > ?
		ORDER BY created_at ASC`
)

func (r *TaskRepo) UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error {
	res, err := r.db.ExecContext(ctx, updateRunningSQL, startedAt, string(id))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

func (r *TaskRepo) UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error {
	res, err := r.db.ExecContext(ctx, updateSuccessSQL, resultJSON, finishedAt, string(id))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

func (r *TaskRepo) UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error {
	res, err := r.db.ExecContext(ctx, updateFailedSQL, errorJSON, finishedAt, string(id))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

func (r *TaskRepo) IncrementRetry(ctx context.Context, id task.TaskID) (int, error) {
	res, err := r.db.ExecContext(ctx, incrementRetrySQL, string(id))
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return 0, ErrTaskNotFound
	}
	var newCount int
	if err := r.db.QueryRowContext(ctx, selectRetrySQL, string(id)).Scan(&newCount); err != nil {
		return 0, err
	}
	return newCount, nil
}

func (r *TaskRepo) ListPendingOrRunningSince(ctx context.Context, since time.Time) ([]task.TaskID, error) {
	rows, err := r.db.QueryContext(ctx, listPendingSinceSQL, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []task.TaskID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, task.TaskID(id))
	}
	return ids, rows.Err()
}
```

- [ ] **Step 4: Run tests**

Run: `IMAGE2_TEST_MYSQL_DSN='image2:image2pass@tcp(127.0.0.1:3306)/image2?parseTime=true&multiStatements=true' go test ./internal/storage/mysql/... -run TestTaskRepo_IncrementRetryAndListPending -count=1 -v`
Expected: PASS.

Without infra: `go test ./internal/storage/mysql/... -run TestTaskRepo_IncrementRetryAndListPending -count=1` — test skips, but compilation must succeed.

- [ ] **Step 5: Commit**

```sh
git add internal/storage/mysql/task_repo.go internal/storage/mysql/task_repo_test.go
git commit -m "feat(mysql): retry_count bump + list pending/running tasks"
```

---

### Task 4.2: Upstream `Edit` (multipart POST)

**Files:**
- Modify: `internal/upstream/client.go`
- Modify: `internal/upstream/client_test.go`

- [ ] **Step 1: Write the failing test**

Append to `internal/upstream/client_test.go`:

```go
func TestClient_Edit_OK(t *testing.T) {
	wantOut := []byte("EDITEDPNG-1")
	var (
		seenPrompt string
		seenN      string
		seenImages [][]byte
		seenMask   []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer up-key" {
			t.Errorf("auth header = %q want Bearer up-key", got)
		}
		ct := r.Header.Get("Content-Type")
		if !strings.HasPrefix(ct, "multipart/form-data") {
			t.Errorf("content-type = %q want multipart/form-data...", ct)
		}
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			t.Errorf("parse multipart: %v", err)
		}
		seenPrompt = r.FormValue("prompt")
		seenN = r.FormValue("n")
		for _, fh := range r.MultipartForm.File["image[]"] {
			f, err := fh.Open()
			if err != nil {
				t.Errorf("open image part: %v", err)
				continue
			}
			b, _ := io.ReadAll(f)
			f.Close()
			seenImages = append(seenImages, b)
		}
		if mhs := r.MultipartForm.File["mask"]; len(mhs) == 1 {
			f, err := mhs[0].Open()
			if err == nil {
				seenMask, _ = io.ReadAll(f)
				f.Close()
			}
		}
		resp := map[string]any{
			"created": 1748428900,
			"data": []map[string]string{
				{"b64_json": base64.StdEncoding.EncodeToString(wantOut)},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	in := []byte("INPUT-1")
	mask := []byte("MASKBYTES")
	c := New(srv.URL, "up-key", 5*time.Second)
	got, err := c.Edit(context.Background(), EditRequest{
		Model:      "gpt-image-2",
		Prompt:     "edit me",
		N:          1,
		Size:       "1024x1024",
		Images:     [][]byte{in},
		ImageMimes: []string{"image/png"},
		Mask:       mask,
		MaskMime:   "image/png",
	})
	if err != nil {
		t.Fatalf("edit: %v", err)
	}
	if got.Created != 1748428900 || len(got.Images) != 1 || string(got.Images[0]) != string(wantOut) {
		t.Fatalf("unexpected: %+v", got)
	}
	if seenPrompt != "edit me" {
		t.Errorf("prompt = %q", seenPrompt)
	}
	if seenN != "1" {
		t.Errorf("n = %q", seenN)
	}
	if len(seenImages) != 1 || string(seenImages[0]) != string(in) {
		t.Errorf("image bytes mismatch: got %v", seenImages)
	}
	if string(seenMask) != string(mask) {
		t.Errorf("mask bytes mismatch: got %q", seenMask)
	}
}

func TestClient_Edit_4xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":"bad mask"}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k", time.Second)
	_, err := c.Edit(context.Background(), EditRequest{
		Prompt: "x", N: 1,
		Images:     [][]byte{[]byte("img")},
		ImageMimes: []string{"image/png"},
	})
	if !errors.Is(err, Err4xx) {
		t.Fatalf("err = %v want Err4xx", err)
	}
	var he *HTTPError
	if !errors.As(err, &he) || he.StatusCode != 422 {
		t.Fatalf("expected HTTPError 422, got %v", err)
	}
}
```

The new test imports `io` and `strings`. Update the import block at the top of `internal/upstream/client_test.go` to:

```go
import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/upstream/...`
Expected: FAIL — `EditRequest` and `(*Client).Edit` undefined.

- [ ] **Step 3: Implement multipart `Edit`**

Replace the body of `internal/upstream/client.go` with:

```go
package upstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"time"
)

var (
	Err4xx     = errors.New("upstream: 4xx response")
	Err5xx     = errors.New("upstream: 5xx response")
	ErrTimeout = errors.New("upstream: timeout")
)

type HTTPError struct {
	StatusCode int
	Body       []byte
	Wrapped    error
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("upstream http %d: %s", e.StatusCode, truncate(e.Body))
}

func (e *HTTPError) Unwrap() error { return e.Wrapped }

func truncate(b []byte) string {
	if len(b) > 200 {
		return string(b[:200]) + "..."
	}
	return string(b)
}

type Client struct {
	baseURL string
	apiKey  string
	hc      *http.Client
}

func New(baseURL, apiKey string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		hc:      &http.Client{Timeout: timeout},
	}
}

type GenerateRequest struct {
	Model        string `json:"model"`
	Prompt       string `json:"prompt"`
	N            int    `json:"n"`
	Size         string `json:"size,omitempty"`
	Quality      string `json:"quality,omitempty"`
	Background   string `json:"background,omitempty"`
	OutputFormat string `json:"output_format,omitempty"`
}

type EditRequest struct {
	Model        string
	Prompt       string
	N            int
	Size         string
	Quality      string
	Background   string
	OutputFormat string
	Images       [][]byte
	ImageMimes   []string
	Mask         []byte
	MaskMime     string
}

type GenerateResponse struct {
	Created int64
	Images  [][]byte
}

type wireResponse struct {
	Created int64 `json:"created"`
	Data    []struct {
		B64JSON string `json:"b64_json"`
	} `json:"data"`
}

func (c *Client) Generate(ctx context.Context, req GenerateRequest) (*GenerateResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	endpoint, err := url.JoinPath(c.baseURL, "/v1/images/generations")
	if err != nil {
		return nil, fmt.Errorf("join url: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	return c.do(httpReq)
}

func (c *Client) Edit(ctx context.Context, req EditRequest) (*GenerateResponse, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	writeField := func(name, value string) error {
		if value == "" {
			return nil
		}
		return mw.WriteField(name, value)
	}
	if err := writeField("model", req.Model); err != nil {
		return nil, fmt.Errorf("write model: %w", err)
	}
	if err := mw.WriteField("prompt", req.Prompt); err != nil {
		return nil, fmt.Errorf("write prompt: %w", err)
	}
	if req.N == 0 {
		req.N = 1
	}
	if err := mw.WriteField("n", strconv.Itoa(req.N)); err != nil {
		return nil, fmt.Errorf("write n: %w", err)
	}
	if err := writeField("size", req.Size); err != nil {
		return nil, fmt.Errorf("write size: %w", err)
	}
	if err := writeField("quality", req.Quality); err != nil {
		return nil, fmt.Errorf("write quality: %w", err)
	}
	if err := writeField("background", req.Background); err != nil {
		return nil, fmt.Errorf("write background: %w", err)
	}
	if err := writeField("output_format", req.OutputFormat); err != nil {
		return nil, fmt.Errorf("write output_format: %w", err)
	}

	for i, img := range req.Images {
		mime := "image/png"
		if i < len(req.ImageMimes) && req.ImageMimes[i] != "" {
			mime = req.ImageMimes[i]
		}
		ext := extForMIME(mime)
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="image[]"; filename="image-%d.%s"`, i, ext))
		h.Set("Content-Type", mime)
		pw, err := mw.CreatePart(h)
		if err != nil {
			return nil, fmt.Errorf("part image %d: %w", i, err)
		}
		if _, err := pw.Write(img); err != nil {
			return nil, fmt.Errorf("write image %d: %w", i, err)
		}
	}
	if len(req.Mask) > 0 {
		mime := req.MaskMime
		if mime == "" {
			mime = "image/png"
		}
		ext := extForMIME(mime)
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="mask"; filename="mask.%s"`, ext))
		h.Set("Content-Type", mime)
		pw, err := mw.CreatePart(h)
		if err != nil {
			return nil, fmt.Errorf("part mask: %w", err)
		}
		if _, err := pw.Write(req.Mask); err != nil {
			return nil, fmt.Errorf("write mask: %w", err)
		}
	}
	if err := mw.Close(); err != nil {
		return nil, fmt.Errorf("close multipart: %w", err)
	}

	endpoint, err := url.JoinPath(c.baseURL, "/v1/images/edits")
	if err != nil {
		return nil, fmt.Errorf("join url: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	httpReq.Header.Set("Content-Type", mw.FormDataContentType())
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	return c.do(httpReq)
}

func (c *Client) do(httpReq *http.Request) (*GenerateResponse, error) {
	resp, err := c.hc.Do(httpReq)
	if err != nil {
		if isTimeout(err) {
			return nil, fmt.Errorf("%w: %s", ErrTimeout, err.Error())
		}
		return nil, fmt.Errorf("upstream do: %w", err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return decode(raw, resp.StatusCode)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: raw, Wrapped: Err4xx}
	default:
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: raw, Wrapped: Err5xx}
	}
}

func decode(raw []byte, status int) (*GenerateResponse, error) {
	var wire wireResponse
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, &HTTPError{StatusCode: status, Body: raw, Wrapped: fmt.Errorf("decode upstream: %w", err)}
	}
	out := &GenerateResponse{Created: wire.Created}
	for i, item := range wire.Data {
		decoded, err := base64.StdEncoding.DecodeString(item.B64JSON)
		if err != nil {
			return nil, fmt.Errorf("decode b64 #%d: %w", i, err)
		}
		out.Images = append(out.Images, decoded)
	}
	return out, nil
}

func extForMIME(mime string) string {
	switch mime {
	case "image/jpeg":
		return "jpg"
	case "image/webp":
		return "webp"
	default:
		return "png"
	}
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	type timeoutErr interface{ Timeout() bool }
	var te timeoutErr
	if errors.As(err, &te) && te.Timeout() {
		return true
	}
	return false
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/upstream/... -count=1 -v`
Expected: PASS for both `TestClient_Generate_*` and `TestClient_Edit_*`.

- [ ] **Step 5: Commit**

```sh
git add internal/upstream/client.go internal/upstream/client_test.go
git commit -m "feat(upstream): multipart Edit endpoint"
```

---

### Task 4.3: Processor `Edit` path

**Files:**
- Modify: `internal/worker/processor.go`
- Modify: `internal/worker/processor_test.go`

- [ ] **Step 1: Write the failing test**

Replace `internal/worker/processor_test.go` with:

```go
package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type fakeTaskRepo struct {
	get      *task.Task
	getErr   error
	running  task.TaskID
	success  task.TaskID
	failed   task.TaskID
	resultJS []byte
	errorJS  []byte
}

func (f *fakeTaskRepo) GetByID(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return f.get, f.getErr
}
func (f *fakeTaskRepo) UpdateRunning(_ context.Context, id task.TaskID, _ time.Time) error {
	f.running = id
	return nil
}
func (f *fakeTaskRepo) UpdateSuccess(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.success = id
	f.resultJS = body
	return nil
}
func (f *fakeTaskRepo) UpdateFailed(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.failed = id
	f.errorJS = body
	return nil
}

type fakeFileRepo struct {
	inserted []*mysqlrepo.File
}

func (f *fakeFileRepo) Insert(_ context.Context, file *mysqlrepo.File) error {
	f.inserted = append(f.inserted, file)
	return nil
}

type fakeStore struct {
	saved [][]byte
}

func (s *fakeStore) Save(_ context.Context, id task.FileID, ext string, content io.Reader) (string, int64, error) {
	body, _ := io.ReadAll(content)
	s.saved = append(s.saved, body)
	return "/data/images/2026/05/29/" + string(id) + "." + ext, int64(len(body)), nil
}

type fakeUpstream struct {
	resp      *upstream.GenerateResponse
	err       error
	errSeq    []error
	calls     int
	editResp  *upstream.GenerateResponse
	editErr   error
	editSeq   []error
	editCalls int
	editReq   upstream.EditRequest
}

func (u *fakeUpstream) Generate(_ context.Context, _ upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	u.calls++
	if len(u.errSeq) > 0 {
		e := u.errSeq[0]
		u.errSeq = u.errSeq[1:]
		if e != nil {
			return nil, e
		}
	} else if u.err != nil {
		return nil, u.err
	}
	return u.resp, nil
}

func (u *fakeUpstream) Edit(_ context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error) {
	u.editCalls++
	u.editReq = req
	if len(u.editSeq) > 0 {
		e := u.editSeq[0]
		u.editSeq = u.editSeq[1:]
		if e != nil {
			return nil, e
		}
	} else if u.editErr != nil {
		return nil, u.editErr
	}
	return u.editResp, nil
}

type fakeClock struct {
	now   time.Time
	slept []time.Duration
}

func (c *fakeClock) Now() time.Time { return c.now }
func (c *fakeClock) Sleep(d time.Duration) {
	c.slept = append(c.slept, d)
	c.now = c.now.Add(d)
}

func newProcessor(t *testing.T, tr *fakeTaskRepo, fr *fakeFileRepo, st *fakeStore, up *fakeUpstream, clk *fakeClock) *Processor {
	t.Helper()
	return &Processor{
		Tasks:         tr,
		Files:         fr,
		Store:         st,
		Upstream:      up,
		Clock:         clk,
		FileURLPrefix: "https://h/v1/files",
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

func TestProcessor_Success(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 2, "size": "1024x1024"})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 42, Images: [][]byte{
		bytes.Repeat([]byte{0x01}, 8),
		bytes.Repeat([]byte{0x02}, 16),
	}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if tr.running != tk.ID || tr.success != tk.ID {
		t.Fatalf("transitions missing: running=%q success=%q", tr.running, tr.success)
	}
	if len(fr.inserted) != 2 || len(st.saved) != 2 {
		t.Fatalf("expected 2 files, got files=%d saves=%d", len(fr.inserted), len(st.saved))
	}
	if !strings.Contains(string(tr.resultJS), `"created":42`) ||
		!strings.Contains(string(tr.resultJS), `"https://h/v1/files/`) {
		t.Fatalf("result payload missing fields: %s", tr.resultJS)
	}
}

func TestProcessor_4xxNoRetry(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{err: wrap4xx()}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process should swallow 4xx: %v", err)
	}
	if up.calls != 1 {
		t.Errorf("must not retry 4xx, calls=%d", up.calls)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed, got %+v", tr)
	}
	if !strings.Contains(string(tr.errorJS), `"upstream_error"`) {
		t.Fatalf("error payload: %s", tr.errorJS)
	}
}

func TestProcessor_5xxRetriesThenFails(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{errSeq: []error{wrap5xx(), wrap5xx(), wrap5xx()}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if up.calls != 3 {
		t.Errorf("expected 1 attempt + 2 retries, got %d", up.calls)
	}
	if len(clk.slept) != 2 || clk.slept[0] != 5*time.Second || clk.slept[1] != 30*time.Second {
		t.Errorf("backoff sequence: %v", clk.slept)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed")
	}
}

func TestProcessor_GetByIDError(t *testing.T) {
	tr := &fakeTaskRepo{getErr: errors.New("db down")}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, &fakeUpstream{}, clk)
	if err := p.Process(context.Background(), "img_x"); err == nil {
		t.Fatal("expected error from GetByID")
	}
}

func TestProcessor_Edit_Success(t *testing.T) {
	in := []byte("INPUT-1")
	mask := []byte("MASKBYTES")
	payload, _ := json.Marshal(map[string]any{
		"model":       "gpt-image-2",
		"prompt":      "edit me",
		"n":           1,
		"size":        "1024x1024",
		"images":      []string{base64.StdEncoding.EncodeToString(in)},
		"image_mimes": []string{"image/png"},
		"mask":        base64.StdEncoding.EncodeToString(mask),
		"mask_mime":   "image/png",
	})
	tk := &task.Task{ID: "img_e", Type: task.TypeEdit, RequestPayload: payload, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	up := &fakeUpstream{editResp: &upstream.GenerateResponse{Created: 99, Images: [][]byte{[]byte("OUT-1")}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if up.editCalls != 1 || up.calls != 0 {
		t.Errorf("expected edit only, generate=%d edit=%d", up.calls, up.editCalls)
	}
	if tr.running != tk.ID || tr.success != tk.ID {
		t.Fatalf("transitions missing: running=%q success=%q", tr.running, tr.success)
	}
	if len(fr.inserted) != 1 || len(st.saved) != 1 || string(st.saved[0]) != "OUT-1" {
		t.Errorf("file persistence failed: files=%d saves=%v", len(fr.inserted), st.saved)
	}
	if len(up.editReq.Images) != 1 || string(up.editReq.Images[0]) != string(in) {
		t.Errorf("decoded images mismatch: %v", up.editReq.Images)
	}
	if string(up.editReq.Mask) != string(mask) {
		t.Errorf("decoded mask mismatch: %q", up.editReq.Mask)
	}
	if !strings.Contains(string(tr.resultJS), `"created":99`) {
		t.Errorf("result payload: %s", tr.resultJS)
	}
}

func TestProcessor_Edit_4xxNoRetry(t *testing.T) {
	payload, _ := json.Marshal(map[string]any{
		"model":       "gpt-image-2",
		"prompt":      "edit me",
		"n":           1,
		"size":        "1024x1024",
		"images":      []string{base64.StdEncoding.EncodeToString([]byte("IN"))},
		"image_mimes": []string{"image/png"},
	})
	tk := &task.Task{ID: "img_e", Type: task.TypeEdit, RequestPayload: payload}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{editErr: wrap4xx()}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process should swallow 4xx: %v", err)
	}
	if up.editCalls != 1 {
		t.Errorf("must not retry 4xx, edit calls=%d", up.editCalls)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed")
	}
}

func wrap4xx() error {
	return &upstream.HTTPError{StatusCode: 400, Body: []byte("bad"), Wrapped: upstream.Err4xx}
}

func wrap5xx() error {
	return &upstream.HTTPError{StatusCode: 502, Body: []byte("oops"), Wrapped: upstream.Err5xx}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/worker/... -count=1`
Expected: FAIL — `(*Client).Edit` not part of `upstreamClient` interface; `editPayload` types absent.

- [ ] **Step 3: Implement processor branching + edit path**

Replace `internal/worker/processor.go` with:

```go
package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type taskRepo interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
	UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error
	UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error
	UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error
}

type fileRepo interface {
	Insert(ctx context.Context, f *mysqlrepo.File) error
}

type localStore interface {
	Save(ctx context.Context, fileID task.FileID, ext string, content io.Reader) (string, int64, error)
}

type upstreamClient interface {
	Generate(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error)
	Edit(ctx context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error)
}

type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realClock struct{}

func (realClock) Now() time.Time        { return time.Now() }
func (realClock) Sleep(d time.Duration) { time.Sleep(d) }

type Processor struct {
	Tasks         taskRepo
	Files         fileRepo
	Store         localStore
	Upstream      upstreamClient
	Clock         Clock
	FileURLPrefix string
	MaxRetries    int
	Backoffs      []time.Duration
}

func NewProcessor(tasks taskRepo, files fileRepo, store localStore, up upstreamClient, fileURLPrefix string) *Processor {
	return &Processor{
		Tasks:         tasks,
		Files:         files,
		Store:         store,
		Upstream:      up,
		Clock:         realClock{},
		FileURLPrefix: fileURLPrefix,
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

type editPayload struct {
	Model        string   `json:"model"`
	Prompt       string   `json:"prompt"`
	N            int      `json:"n"`
	Size         string   `json:"size,omitempty"`
	Quality      string   `json:"quality,omitempty"`
	Background   string   `json:"background,omitempty"`
	OutputFormat string   `json:"output_format,omitempty"`
	Images       []string `json:"images"`
	ImageMimes   []string `json:"image_mimes"`
	Mask         string   `json:"mask,omitempty"`
	MaskMime     string   `json:"mask_mime,omitempty"`
}

func (p *Processor) Process(ctx context.Context, id task.TaskID) error {
	t, err := p.Tasks.GetByID(ctx, id)
	if err != nil {
		return fmt.Errorf("get task: %w", err)
	}
	if err := p.Tasks.UpdateRunning(ctx, t.ID, p.Clock.Now()); err != nil {
		return fmt.Errorf("mark running: %w", err)
	}
	switch t.Type {
	case task.TypeEdit:
		return p.processEdit(ctx, t)
	default:
		return p.processGeneration(ctx, t)
	}
}

func (p *Processor) processGeneration(ctx context.Context, t *task.Task) error {
	var req upstream.GenerateRequest
	if err := json.Unmarshal(t.RequestPayload, &req); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if req.N == 0 {
		req.N = 1
	}

	resp, err := p.callWithRetry(ctx, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	return p.persistResult(ctx, t.ID, req.OutputFormat, resp)
}

func (p *Processor) processEdit(ctx context.Context, t *task.Task) error {
	var ep editPayload
	if err := json.Unmarshal(t.RequestPayload, &ep); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if ep.N == 0 {
		ep.N = 1
	}
	images := make([][]byte, 0, len(ep.Images))
	for i, b64 := range ep.Images {
		decoded, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "invalid_request_error", "code": "invalid_request",
					"message": fmt.Sprintf("decode image #%d: %s", i, err.Error()),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		images = append(images, decoded)
	}
	var mask []byte
	if ep.Mask != "" {
		decoded, err := base64.StdEncoding.DecodeString(ep.Mask)
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "invalid_request_error", "code": "invalid_request",
					"message": "decode mask: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		mask = decoded
	}

	req := upstream.EditRequest{
		Model: ep.Model, Prompt: ep.Prompt, N: ep.N, Size: ep.Size,
		Quality: ep.Quality, Background: ep.Background, OutputFormat: ep.OutputFormat,
		Images: images, ImageMimes: ep.ImageMimes, Mask: mask, MaskMime: ep.MaskMime,
	}
	resp, err := p.callEditWithRetry(ctx, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	return p.persistResult(ctx, t.ID, ep.OutputFormat, resp)
}

func (p *Processor) persistResult(ctx context.Context, taskID task.TaskID, outputFormat string, resp *upstream.GenerateResponse) error {
	data := make([]map[string]any, 0, len(resp.Images))
	for i, img := range resp.Images {
		fid := task.NewFileID()
		ext := pickExt(outputFormat)
		path, size, err := p.Store.Save(ctx, fid, ext, bytesReader(img))
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to persist image: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, taskID, body, p.Clock.Now())
			return nil
		}
		if err := p.Files.Insert(ctx, &mysqlrepo.File{
			FileID:      fid,
			TaskID:      taskID,
			IndexInTask: i,
			LocalPath:   path,
			MimeType:    mimeFor(ext),
			SizeBytes:   size,
			CreatedAt:   p.Clock.Now(),
		}); err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to record file: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, taskID, body, p.Clock.Now())
			return nil
		}
		data = append(data, map[string]any{"url": p.FileURLPrefix + "/" + string(fid)})
	}
	resultJSON, _ := json.Marshal(map[string]any{
		"created": resp.Created,
		"data":    data,
	})
	return p.Tasks.UpdateSuccess(ctx, taskID, resultJSON, p.Clock.Now())
}

func (p *Processor) callWithRetry(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		resp, err := p.Upstream.Generate(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func (p *Processor) callEditWithRetry(ctx context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		resp, err := p.Upstream.Edit(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func buildErrorPayload(err error) []byte {
	typeStr := "server_error"
	code := "upstream_error"
	if errors.Is(err, upstream.Err4xx) {
		typeStr = "invalid_request_error"
	}
	if errors.Is(err, upstream.ErrTimeout) {
		code = "upstream_timeout"
	}
	body, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"type":    typeStr,
			"code":    code,
			"message": err.Error(),
		},
	})
	return body
}

func pickExt(out string) string {
	switch out {
	case "jpeg", "jpg":
		return "jpg"
	case "webp":
		return "webp"
	default:
		return "png"
	}
}

func mimeFor(ext string) string {
	switch ext {
	case "jpg":
		return "image/jpeg"
	case "webp":
		return "image/webp"
	default:
		return "image/png"
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/worker/... -count=1 -v`
Expected: PASS — generation tests still pass and the two new edit tests pass.

- [ ] **Step 5: Commit**

```sh
git add internal/worker/processor.go internal/worker/processor_test.go
git commit -m "feat(worker): edit task type processing"
```

---

### Task 4.4: Edit HTTP handler

**Files:**
- Create: `internal/api/handler_edit.go`
- Create: `internal/api/handler_edit_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/api/handler_edit_test.go`:

```go
package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

// pngBytes is a minimal valid PNG (1x1 transparent) so http.DetectContentType
// returns "image/png". The IHDR + IDAT + IEND layout is intentionally minimal.
var pngBytes = []byte{
	0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
	0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
	0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
	0x08, 0x06, 0x00, 0x00, 0x00, 0x1F, 0x15, 0xC4,
	0x89, 0x00, 0x00, 0x00, 0x0A, 0x49, 0x44, 0x41,
	0x54, 0x78, 0x9C, 0x63, 0x00, 0x01, 0x00, 0x00,
	0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00,
	0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE,
	0x42, 0x60, 0x82,
}

func writeImagePart(t *testing.T, mw *multipart.Writer, field, filename, ct string, data []byte) {
	t.Helper()
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="`+field+`"; filename="`+filename+`"`)
	h.Set("Content-Type", ct)
	pw, err := mw.CreatePart(h)
	if err != nil {
		t.Fatalf("create part: %v", err)
	}
	if _, err := pw.Write(data); err != nil {
		t.Fatalf("write part: %v", err)
	}
}

func TestEditHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_e", Status: task.StatusPending}}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("model", "gpt-image-2"); err != nil {
		t.Fatalf("model: %v", err)
	}
	if err := mw.WriteField("prompt", "make it shiny"); err != nil {
		t.Fatalf("prompt: %v", err)
	}
	if err := mw.WriteField("n", "1"); err != nil {
		t.Fatalf("n: %v", err)
	}
	if err := mw.WriteField("size", "1024x1024"); err != nil {
		t.Fatalf("size: %v", err)
	}
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	writeImagePart(t, mw, "mask", "m.png", "image/png", pngBytes)
	if err := mw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Callback-Url", "https://hook.example.com/cb")
	req.Header.Set("X-Callback-Secret", "shh")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != 202 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"task_id":"img_e"`) {
		t.Fatalf("body=%s", w.Body.String())
	}
	if svc.gotReq.Type != task.TypeEdit {
		t.Errorf("type wrong: %v", svc.gotReq.Type)
	}
	if svc.gotReq.APIKeyID != 11 {
		t.Errorf("api key id not propagated: %+v", svc.gotReq)
	}
	if svc.gotReq.CallbackURL != "https://hook.example.com/cb" || svc.gotReq.CallbackSecret != "shh" {
		t.Errorf("callback not propagated: %+v", svc.gotReq)
	}

	var got map[string]any
	if err := json.Unmarshal(svc.gotReq.RequestPayload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	images, ok := got["images"].([]any)
	if !ok || len(images) != 1 {
		t.Fatalf("images = %v", got["images"])
	}
	decoded, err := base64.StdEncoding.DecodeString(images[0].(string))
	if err != nil {
		t.Fatalf("b64 decode: %v", err)
	}
	if !bytes.Equal(decoded, pngBytes) {
		t.Fatalf("image bytes round-trip mismatch")
	}
	if got["mask"].(string) == "" {
		t.Errorf("mask missing in payload")
	}
	if mimes, _ := got["image_mimes"].([]any); len(mimes) != 1 || mimes[0].(string) != "image/png" {
		t.Errorf("image_mimes = %v", got["image_mimes"])
	}
	if got["mask_mime"].(string) != "image/png" {
		t.Errorf("mask_mime = %v", got["mask_mime"])
	}
}

func TestEditHandler_RejectsMissingPrompt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("model", "gpt-image-2")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_prompt") {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestEditHandler_RejectsBadMime(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("prompt", "x")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.txt", "text/plain", []byte("not an image"))
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_image_type") {
		t.Fatalf("body=%s", w.Body.String())
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run TestEditHandler -count=1`
Expected: FAIL — `EditHandler` undefined.

- [ ] **Step 3: Implement `internal/api/handler_edit.go`**

```go
package api

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

const (
	editMaxImages       = 10
	editMaxBytesPerFile = 10 << 20 // 10 MiB
	editMaxMemory       = 64 << 20 // 64 MiB
)

var allowedEditMIMEs = map[string]struct{}{
	"image/png":  {},
	"image/jpeg": {},
	"image/webp": {},
}

func EditHandler(svc TaskService) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := c.Request.ParseMultipartForm(editMaxMemory); err != nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed multipart body.", ""))
			return
		}
		form := c.Request.MultipartForm
		if form == nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed multipart body.", ""))
			return
		}

		prompt := c.PostForm("prompt")
		if prompt == "" {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is required.", "prompt"))
			return
		}
		if len(prompt) > 4000 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is too long.", "prompt"))
			return
		}

		n := 1
		if v := c.PostForm("n"); v != "" {
			parsed, err := strconv.Atoi(v)
			if err != nil || parsed < 1 || parsed > 10 {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_n", "n must be in [1,10].", "n"))
				return
			}
			n = parsed
		}

		size := c.PostForm("size")
		if size == "" {
			size = "1024x1024"
		}
		if _, ok := allowedSizes[size]; !ok {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_size", "size not supported.", "size"))
			return
		}

		files := form.File["image"]
		if len(files) == 0 || len(files) > editMaxImages {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "image must contain 1-10 files.", "image"))
			return
		}

		imageBytes := make([][]byte, 0, len(files))
		imageMIMEs := make([]string, 0, len(files))
		for _, fh := range files {
			if fh.Size > editMaxBytesPerFile {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "image exceeds 10MB.", "image"))
				return
			}
			f, err := fh.Open()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "failed to open image.", "image"))
				return
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "failed to read image.", "image"))
				return
			}
			head := data
			if len(head) > 512 {
				head = head[:512]
			}
			sniffed := http.DetectContentType(head)
			if _, ok := allowedEditMIMEs[sniffed]; !ok {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image_type", "image content-type not supported.", "image"))
				return
			}
			declared := fh.Header.Get("Content-Type")
			if declared != "" && declared != sniffed {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image_type", "image content-type mismatches actual bytes.", "image"))
				return
			}
			imageBytes = append(imageBytes, data)
			imageMIMEs = append(imageMIMEs, sniffed)
		}

		var maskB64 string
		var maskMIME string
		if maskFiles := form.File["mask"]; len(maskFiles) > 0 {
			mh := maskFiles[0]
			if mh.Size > editMaxBytesPerFile {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "mask exceeds 10MB.", "mask"))
				return
			}
			f, err := mh.Open()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "failed to open mask.", "mask"))
				return
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "failed to read mask.", "mask"))
				return
			}
			head := data
			if len(head) > 512 {
				head = head[:512]
			}
			sniffed := http.DetectContentType(head)
			if _, ok := allowedEditMIMEs[sniffed]; !ok {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask_type", "mask content-type not supported.", "mask"))
				return
			}
			declared := mh.Header.Get("Content-Type")
			if declared != "" && declared != sniffed {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask_type", "mask content-type mismatches actual bytes.", "mask"))
				return
			}
			maskB64 = base64.StdEncoding.EncodeToString(data)
			maskMIME = sniffed
		}

		b64Images := make([]string, 0, len(imageBytes))
		for _, b := range imageBytes {
			b64Images = append(b64Images, base64.StdEncoding.EncodeToString(b))
		}

		payload := map[string]any{
			"model":         c.PostForm("model"),
			"prompt":        prompt,
			"n":             n,
			"size":          size,
			"quality":       c.PostForm("quality"),
			"background":    c.PostForm("background"),
			"output_format": c.PostForm("output_format"),
			"images":        b64Images,
			"image_mimes":   imageMIMEs,
			"mask":          maskB64,
			"mask_mime":     maskMIME,
		}
		raw, _ := json.Marshal(payload)

		k, _ := APIKeyFromContext(c)
		t, err := svc.CreateTask(c.Request.Context(), task.CreateRequest{
			APIKeyID:       k.ID,
			Type:           task.TypeEdit,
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

Run: `go test ./internal/api/... -run TestEditHandler -count=1 -v`
Expected: PASS for all three edit handler subtests, and the existing api tests still pass.

- [ ] **Step 5: Commit**

```sh
git add internal/api/handler_edit.go internal/api/handler_edit_test.go
git commit -m "feat(api): POST /v1/images/edits"
```

---

### Task 4.5: Reaper (XAUTOCLAIM PEL recovery)

**Files:**
- Create: `internal/queue/reaper.go`
- Create: `internal/queue/reaper_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/queue/reaper_test.go`:

```go
package queue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestReaper_ClaimOnceReclaimsIdle(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	if err := rdb.XGroupCreateMkStream(ctx, "image:queue", "workers", "$").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}
	if _, err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: "image:queue",
		Values: map[string]any{"task_id": "img_stuck"},
	}).Result(); err != nil {
		t.Fatalf("xadd: %v", err)
	}
	streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    "workers",
		Consumer: "dead-worker",
		Streams:  []string{"image:queue", ">"},
		Count:    1,
	}).Result()
	if err != nil {
		t.Fatalf("xreadgroup: %v", err)
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		t.Fatalf("dead-worker did not receive entry")
	}

	// Advance idle time past min-idle so XAUTOCLAIM picks it up.
	mr.FastForward(20 * time.Minute)

	r := NewReaper(rdb, "image:queue", "workers", "reaper", 15*time.Minute)
	msgIDs, taskIDs, err := r.ClaimOnce(ctx, 10)
	if err != nil {
		t.Fatalf("claim once: %v", err)
	}
	if len(msgIDs) != 1 || len(taskIDs) != 1 {
		t.Fatalf("expected 1 reclaim, got msgs=%v tasks=%v", msgIDs, taskIDs)
	}
	if taskIDs[0] != "img_stuck" {
		t.Errorf("task = %q want img_stuck", taskIDs[0])
	}
	if msgIDs[0] == "" {
		t.Errorf("empty msg id")
	}
}

func TestReaper_RunStopsOnContext(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	if err := rdb.XGroupCreateMkStream(context.Background(), "image:queue", "workers", "$").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}

	r := NewReaper(rdb, "image:queue", "workers", "reaper", 15*time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx, 10*time.Millisecond, func(_ context.Context, _, _ string) error { return nil })
	}()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run returned err: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after ctx cancel")
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/queue/... -run TestReaper -count=1`
Expected: FAIL — `Reaper`, `NewReaper`, `(*Reaper).ClaimOnce`, `(*Reaper).Run` undefined.

- [ ] **Step 3: Implement `internal/queue/reaper.go`**

```go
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
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/queue/... -run TestReaper -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/queue/reaper.go internal/queue/reaper_test.go
git commit -m "feat(queue): reaper with XAUTOCLAIM"
```

---

### Task 4.6: Reaper handler + boot recovery

**Files:**
- Create: `internal/worker/recovery.go`
- Create: `internal/worker/recovery_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/worker/recovery_test.go`:

```go
package worker

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/baixuejie/image-2/internal/queue"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
)

type fakeRecoveryRepo struct {
	mu       sync.Mutex
	retries  map[task.TaskID]int
	failed   map[task.TaskID][]byte
	missing  map[task.TaskID]bool
	listResp []task.TaskID
}

func newFakeRecoveryRepo() *fakeRecoveryRepo {
	return &fakeRecoveryRepo{
		retries: map[task.TaskID]int{},
		failed:  map[task.TaskID][]byte{},
		missing: map[task.TaskID]bool{},
	}
}

func (f *fakeRecoveryRepo) IncrementRetry(_ context.Context, id task.TaskID) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.missing[id] {
		return 0, mysqlrepo.ErrTaskNotFound
	}
	f.retries[id]++
	return f.retries[id], nil
}

func (f *fakeRecoveryRepo) UpdateFailed(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed[id] = append([]byte(nil), body...)
	return nil
}

func (f *fakeRecoveryRepo) ListPendingOrRunningSince(_ context.Context, _ time.Time) ([]task.TaskID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]task.TaskID, len(f.listResp))
	copy(out, f.listResp)
	return out, nil
}

type fakeProducer struct {
	mu        sync.Mutex
	published []string
	err       error
}

func (p *fakeProducer) Publish(_ context.Context, taskID string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return "", p.err
	}
	p.published = append(p.published, taskID)
	return "1-0", nil
}

func (p *fakeProducer) snapshot() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.published))
	copy(out, p.published)
	return out
}

type spyAcker struct {
	mu   sync.Mutex
	acks [][]string
}

func (s *spyAcker) XAck(_ context.Context, stream, group string, ids ...string) *redis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := append([]string{stream, group}, ids...)
	s.acks = append(s.acks, entry)
	cmd := redis.NewIntCmd(context.Background())
	cmd.SetVal(int64(len(ids)))
	return cmd
}

func (s *spyAcker) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.acks)
}

type queuedClaim struct {
	msgIDs  []string
	taskIDs []string
}

type fakeClaimer struct {
	mu     sync.Mutex
	queue  []queuedClaim
	calls  int
	errOn  int
	errVal error
}

func (c *fakeClaimer) ClaimOnce(_ context.Context, _ int64) ([]string, []string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.errOn > 0 && c.calls == c.errOn {
		return nil, nil, c.errVal
	}
	if len(c.queue) == 0 {
		return nil, nil, nil
	}
	q := c.queue[0]
	c.queue = c.queue[1:]
	return q.msgIDs, q.taskIDs, nil
}

func TestReaperHandler_RepublishesUnderBudget(t *testing.T) {
	repo := newFakeRecoveryRepo()
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	if err := h(context.Background(), "1-0", "img_under"); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if got := prod.snapshot(); len(got) != 1 || got[0] != "img_under" {
		t.Errorf("publisher = %v want [img_under]", got)
	}
	if ack.count() != 1 {
		t.Errorf("xack count = %d want 1", ack.count())
	}
	if len(repo.failed) != 0 {
		t.Errorf("UpdateFailed should not be called: %v", repo.failed)
	}
}

func TestReaperHandler_FailsAtBudget(t *testing.T) {
	repo := newFakeRecoveryRepo()
	repo.retries["img_over"] = 3 // next IncrementRetry returns 4
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	if err := h(context.Background(), "2-0", "img_over"); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if got := prod.snapshot(); len(got) != 0 {
		t.Errorf("publisher should not fire over budget: %v", got)
	}
	if ack.count() != 1 {
		t.Errorf("xack count = %d want 1", ack.count())
	}
	body, ok := repo.failed[task.TaskID("img_over")]
	if !ok {
		t.Fatalf("UpdateFailed not called; got %v", repo.failed)
	}
	if !bytes.Contains(body, []byte("retry_budget_exceeded")) {
		t.Errorf("error body missing code: %s", body)
	}
}

func TestReaperHandler_DropsMissingTask(t *testing.T) {
	repo := newFakeRecoveryRepo()
	repo.missing[task.TaskID("img_gone")] = true
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	if err := h(context.Background(), "3-0", "img_gone"); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if got := prod.snapshot(); len(got) != 0 {
		t.Errorf("publisher should not fire on missing: %v", got)
	}
	if ack.count() != 1 {
		t.Errorf("xack count = %d want 1", ack.count())
	}
	if len(repo.failed) != 0 {
		t.Errorf("UpdateFailed should not be called: %v", repo.failed)
	}
}

type errRepo struct{ fakeRecoveryRepo }

func (e *errRepo) IncrementRetry(_ context.Context, _ task.TaskID) (int, error) {
	return 0, errors.New("db kaboom")
}

func TestReaperHandler_SkipsAckOnIncrementError(t *testing.T) {
	repo := &errRepo{fakeRecoveryRepo: *newFakeRecoveryRepo()}
	prod := &fakeProducer{}
	ack := &spyAcker{}

	h := ReaperHandler(repo, ack, prod, "image:queue", "workers", 3)
	err := h(context.Background(), "4-0", "img_x")
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if ack.count() != 0 {
		t.Errorf("xack count = %d want 0 (must leave PEL)", ack.count())
	}
	if got := prod.snapshot(); len(got) != 0 {
		t.Errorf("publisher should not fire: %v", got)
	}
}

func TestBootRecover_StopsAfterEmptyDrain(t *testing.T) {
	repo := newFakeRecoveryRepo()
	prod := &fakeProducer{}
	ack := &spyAcker{}
	claim := &fakeClaimer{queue: []queuedClaim{
		{msgIDs: []string{"a-0"}, taskIDs: []string{"img_drain"}},
	}}

	calls := 0
	handler := func(_ context.Context, msgID, taskID string) error {
		calls++
		return nil
	}
	if err := BootRecover(context.Background(), ack, repo, prod, claim, "image:queue", "workers", time.Now().Add(-time.Hour), handler); err != nil {
		t.Fatalf("boot recover: %v", err)
	}
	if calls != 1 {
		t.Errorf("handler calls = %d want 1", calls)
	}
	if claim.calls < 2 {
		t.Errorf("claimer calls = %d want >=2 (drain + empty)", claim.calls)
	}
}

func TestBootRecover_ReclaimsAndReconciles(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	if err := rdb.XGroupCreateMkStream(ctx, "image:queue", "workers", "$").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}
	if _, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: "image:queue", Values: map[string]any{"task_id": "img_a"}}).Result(); err != nil {
		t.Fatalf("xadd a: %v", err)
	}
	if _, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: "image:queue", Values: map[string]any{"task_id": "img_b"}}).Result(); err != nil {
		t.Fatalf("xadd b: %v", err)
	}
	if _, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    "workers",
		Consumer: "dead-worker",
		Streams:  []string{"image:queue", ">"},
		Count:    10,
	}).Result(); err != nil {
		t.Fatalf("xreadgroup: %v", err)
	}

	repo := newFakeRecoveryRepo()
	repo.listResp = []task.TaskID{task.TaskID("img_extra")}
	prod := &fakeProducer{}

	claimer := queue.NewReaper(rdb, "image:queue", "workers", "boot-recover", 0)
	handler := ReaperHandler(repo, rdb, prod, "image:queue", "workers", 3)

	if err := BootRecover(ctx, rdb, repo, prod, claimer, "image:queue", "workers", time.Now().Add(-24*time.Hour), handler); err != nil {
		t.Fatalf("boot recover: %v", err)
	}

	got := prod.snapshot()
	want := map[string]bool{"img_a": false, "img_b": false, "img_extra": false}
	for _, id := range got {
		if _, ok := want[id]; ok {
			want[id] = true
		}
	}
	for id, seen := range want {
		if !seen {
			t.Errorf("expected republish of %s; published=%v", id, got)
		}
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/worker/... -run TestReaperHandler -count=1`
Expected: FAIL — `ReaperHandler` and `BootRecover` undefined.

- [ ] **Step 3: Implement `internal/worker/recovery.go`**

```go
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
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/worker/... -run "TestReaperHandler|TestBootRecover" -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/worker/recovery.go internal/worker/recovery_test.go
git commit -m "feat(worker): reaper handler + boot recovery"
```

---

### Task 4.7: Wire Phase 4 + verify + tag

**Files:**
- Modify: `internal/api/server.go`
- Modify: `cmd/server/main.go`

- [ ] **Step 1: Add the edits route to `internal/api/server.go`**

Replace the file with:

```go
package api

import (
	"context"
	"io"
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/ratelimit"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type FileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type LocalFiles interface {
	Open(path string) (io.ReadCloser, error)
}

type Deps struct {
	Registry    *prometheus.Registry
	Metrics     *metrics.Metrics
	APIKeys     APIKeyFinder
	RateLimiter *ratelimit.Limiter
	TaskService TaskService
	Files       FileFinder
	LocalFiles  LocalFiles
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
		v1.POST("/images/edits", EditHandler(d.TaskService))
		v1.GET("/tasks/:task_id", TaskHandler(d.TaskService))
		if d.Files != nil && d.LocalFiles != nil {
			v1.GET("/files/:file_id", FileHandler(d.Files, d.LocalFiles))
		}
	}

	return r
}
```

- [ ] **Step 2: Wire boot recovery + reaper goroutine in `cmd/server/main.go`**

Replace the file with:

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
	"github.com/baixuejie/image-2/internal/storage/localfile"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
	"github.com/baixuejie/image-2/internal/worker"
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
	fileRepo := mysqlrepo.NewFileRepo(db)
	limiter := ratelimit.New(rdb)
	producer := queue.NewProducer(rdb, "image:queue")
	svc := task.NewService(taskRepo, producer)
	store := localfile.New(cfg.Storage.Local.BaseDir)
	upClient := upstream.New(cfg.Upstream.BaseURL, cfg.Upstream.APIKey, cfg.Worker.UpstreamTimeout)
	processor := worker.NewProcessor(taskRepo, fileRepo, store, upClient, cfg.Storage.Local.FileURLPrefix)

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	handler := api.NewServer(api.Deps{
		Registry:    reg,
		Metrics:     m,
		APIKeys:     apiKeyRepo,
		RateLimiter: limiter,
		TaskService: svc,
		Files:       fileRepo,
		LocalFiles:  store,
	})

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	retryMax := cfg.Worker.RetryMax
	if retryMax <= 0 {
		retryMax = 3
	}

	bootReaper := queue.NewReaper(rdb, "image:queue", "workers", "boot-recover", 0)
	bootHandler := worker.ReaperHandler(taskRepo, rdb, producer, "image:queue", "workers", retryMax)
	bootCtx, bootCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := worker.BootRecover(bootCtx, rdb, taskRepo, producer, bootReaper, "image:queue", "workers", time.Now().Add(-24*time.Hour), bootHandler); err != nil {
		logger.Error("boot recover", zap.Error(err))
	}
	bootCancel()

	poolCtx, poolCancel := context.WithCancel(context.Background())
	defer poolCancel()
	pool := worker.NewPool(cfg.Worker.PoolSize, func() worker.Consumer {
		return queue.NewConsumer(rdb, "image:queue", "workers")
	}, func(ctx context.Context, taskID string) error {
		return processor.Process(ctx, task.TaskID(taskID))
	})
	go func() {
		logger.Info("worker pool starting", zap.Int("size", cfg.Worker.PoolSize))
		if err := pool.Start(poolCtx); err != nil {
			logger.Error("worker pool exited", zap.Error(err))
		}
	}()

	reaperCtx, reaperCancel := context.WithCancel(context.Background())
	defer reaperCancel()
	minIdle := cfg.Reaper.PELTimeout
	if minIdle <= 0 {
		minIdle = 15 * time.Minute
	}
	reaperInterval := cfg.Reaper.PELTimeout
	if reaperInterval <= 0 {
		reaperInterval = time.Minute
	}
	liveReaper := queue.NewReaper(rdb, "image:queue", "workers", "reaper", minIdle)
	liveHandler := worker.ReaperHandler(taskRepo, rdb, producer, "image:queue", "workers", retryMax)
	go func() {
		logger.Info("reaper starting", zap.Duration("interval", reaperInterval), zap.Duration("min_idle", minIdle))
		if err := liveReaper.Run(reaperCtx, reaperInterval, liveHandler); err != nil {
			logger.Error("reaper exited", zap.Error(err))
		}
	}()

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

	reaperCancel()
	poolCancel()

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

- [ ] **Step 3: Verify build**

Run: `go build ./...`
Expected: exit 0.

- [ ] **Step 4: Verify tests**

Run: `go test ./... -count=1`
Expected: PASS for all packages. The MySQL integration tests skip cleanly when `IMAGE2_TEST_MYSQL_DSN` is unset; that is acceptable.

- [ ] **Step 5: Commit + tag**

```sh
git add internal/api/server.go cmd/server/main.go
git commit -m "feat(server): wire edits route + boot recovery + reaper for Phase 4"
git tag -a phase-4-edits-reaper -m "Phase 4: edits + reaper + boot recovery"
```


---

# Phase 5: Callbacks + SSRF + Integration

**Phase Goal:** On task completion, if `callback_url` is set, enqueue to `image:callback:queue`. A callback worker computes HMAC-SHA256, POSTs the response body, and retries with `1s/5s/30s/2m/10m` backoff (max 5 attempts). URLs in private CIDRs are rejected at task creation time. End-to-end `dockertest` integration tests.

**Phase Verification:**

1. Unit tests on signer + url guard (private CIDRs 10/8, 172.16/12, 192.168/16, 127/8, 169.254/16 all rejected)
2. Integration: create task with callback_url pointing at a `httptest.Server` → assert it received signed body with matching HMAC
3. `git tag -a phase-5-callbacks -m "Phase 5: callbacks + SSRF + integration"`

---

### Task 5.1: HMAC-SHA256 callback signer

**Files:**
- Create: `internal/callback/signer.go` (HMAC-SHA256 signer used to sign outgoing callback bodies)
- Create: `internal/callback/signer_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/callback/signer_test.go`:

```go
package callback

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestSign_EmptySecretReturnsEmpty(t *testing.T) {
	if got := Sign("", []byte("anything")); got != "" {
		t.Fatalf("expected empty, got %q", got)
	}
}

func TestSign_KnownVector(t *testing.T) {
	mac := hmac.New(sha256.New, []byte("key"))
	mac.Write([]byte("hello world"))
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if got := Sign("key", []byte("hello world")); got != want {
		t.Fatalf("Sign mismatch:\n got %q\nwant %q", got, want)
	}
}

func TestSign_DifferentBodiesProduceDifferentSigs(t *testing.T) {
	a := Sign("key", []byte("body-a"))
	b := Sign("key", []byte("body-b"))
	if a == b {
		t.Fatalf("expected different sigs, got %q == %q", a, b)
	}
	if a == "" || b == "" {
		t.Fatalf("expected non-empty sigs, got %q / %q", a, b)
	}
}
```
- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/callback/... -run TestSign -count=1`
Expected: FAIL — `Sign` undefined (package `callback` does not exist yet).

- [ ] **Step 3: Implement `internal/callback/signer.go`**

```go
package callback

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// Sign returns "sha256=" + hex(hmac_sha256(secret, body)).
// When secret is empty, Sign returns "" so callers can omit the
// X-Signature header entirely for callbacks that opted out of signing.
func Sign(secret string, body []byte) string {
	if secret == "" {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/callback/... -run TestSign -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/callback/signer.go internal/callback/signer_test.go
git commit -m "feat(callback): hmac-sha256 signer"
```

---

### Task 5.2: SSRF URL guard

**Files:**
- Create: `internal/callback/urlguard.go` (validates callback URLs against private/loopback/link-local ranges)
- Create: `internal/callback/urlguard_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/callback/urlguard_test.go`:

```go
package callback

import (
	"errors"
	"net"
	"strings"
	"testing"
)

func fakeResolver(m map[string][]net.IP) func(host string) ([]net.IP, error) {
	return func(host string) ([]net.IP, error) {
		if ips, ok := m[host]; ok {
			return ips, nil
		}
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
}

func TestValidator_RejectsBadScheme(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	for _, raw := range []string{
		"ftp://example.com/cb",
		"file:///etc/passwd",
		"javascript:alert(1)",
		"gopher://x/",
	} {
		if err := v.Validate(raw); !errors.Is(err, ErrInvalidCallbackURL) {
			t.Errorf("Validate(%q) err=%v, want ErrInvalidCallbackURL", raw, err)
		}
	}
}

func TestValidator_RejectsEmptyHost(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	if err := v.Validate("https:///path"); !errors.Is(err, ErrInvalidCallbackURL) {
		t.Fatalf("err=%v, want ErrInvalidCallbackURL", err)
	}
}

func TestValidator_RejectsBareIPLiterals(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	for _, raw := range []string{
		"http://10.0.0.5/cb",
		"http://172.16.5.4/cb",
		"http://192.168.1.1/cb",
		"http://127.0.0.1/cb",
		"http://169.254.169.254/cb",
		"http://[::1]/cb",
		"http://[fc00::1]/cb",
		"http://[fe80::1]/cb",
		"http://0.0.0.0/cb",
	} {
		if err := v.Validate(raw); !errors.Is(err, ErrInvalidCallbackURL) {
			t.Errorf("Validate(%q) err=%v, want ErrInvalidCallbackURL", raw, err)
		}
	}
}

func TestValidator_RejectsHostnameResolvingToPrivateIP(t *testing.T) {
	v := &Validator{resolver: fakeResolver(map[string][]net.IP{
		"internal.example.com": {net.ParseIP("192.168.1.1")},
	})}
	if err := v.Validate("https://internal.example.com/cb"); !errors.Is(err, ErrInvalidCallbackURL) {
		t.Fatalf("err=%v, want ErrInvalidCallbackURL", err)
	}
}

func TestValidator_AcceptsPublicIP(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	if err := v.Validate("https://8.8.8.8/cb"); err != nil {
		t.Fatalf("Validate public ip err=%v", err)
	}
}

func TestValidator_AcceptsPublicHostname(t *testing.T) {
	v := &Validator{resolver: fakeResolver(map[string][]net.IP{
		"hook.example.com": {net.ParseIP("8.8.8.8")},
	})}
	if err := v.Validate("https://hook.example.com/cb"); err != nil {
		t.Fatalf("Validate public hostname err=%v", err)
	}
}

func TestValidator_PropagatesResolverError(t *testing.T) {
	v := &Validator{resolver: fakeResolver(nil)}
	err := v.Validate("https://nope.invalid/cb")
	if err == nil {
		t.Fatal("expected resolver failure to surface")
	}
	if !errors.Is(err, ErrInvalidCallbackURL) && !strings.Contains(err.Error(), "no such host") {
		t.Fatalf("unexpected err: %v", err)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/callback/... -run TestValidator -count=1`
Expected: FAIL — `Validator` and `ErrInvalidCallbackURL` undefined.

- [ ] **Step 3: Implement `internal/callback/urlguard.go`**

```go
package callback

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// ErrInvalidCallbackURL is returned for any URL that fails scheme, host, or
// SSRF-range checks. Callers compare with errors.Is.
var ErrInvalidCallbackURL = errors.New("invalid_callback_url")

// Validator enforces the SSRF policy for outgoing callback URLs.
// resolver is injectable so tests don't hit real DNS.
type Validator struct {
	resolver func(host string) ([]net.IP, error)
}

// NewValidator returns a Validator backed by net.LookupIP.
func NewValidator() *Validator {
	return &Validator{resolver: net.LookupIP}
}

var blockedCIDRs = func() []*net.IPNet {
	cidrs := []string{
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"127.0.0.0/8",
		"169.254.0.0/16",
		"0.0.0.0/8",
		"::1/128",
		"fc00::/7",
		"fe80::/10",
	}
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		_, n, err := net.ParseCIDR(c)
		if err != nil {
			panic("urlguard: bad CIDR " + c + ": " + err.Error())
		}
		out = append(out, n)
	}
	return out
}()

func ipBlocked(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsUnspecified() || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsInterfaceLocalMulticast() {
		return true
	}
	for _, n := range blockedCIDRs {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// Validate rejects:
//   - non-http/https schemes
//   - empty host
//   - bare IP literals in private/loopback/link-local ranges
//   - hostnames whose A/AAAA records resolve to any blocked IP
func (v *Validator) Validate(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrInvalidCallbackURL, err.Error())
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: scheme %q not allowed", ErrInvalidCallbackURL, u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("%w: empty host", ErrInvalidCallbackURL)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ipBlocked(ip) {
			return fmt.Errorf("%w: ip %s in blocked range", ErrInvalidCallbackURL, ip)
		}
		return nil
	}
	resolver := v.resolver
	if resolver == nil {
		resolver = net.LookupIP
	}
	ips, err := resolver(host)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", host, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("%w: no addresses for host %s", ErrInvalidCallbackURL, host)
	}
	for _, ip := range ips {
		if ipBlocked(ip) {
			return fmt.Errorf("%w: %s resolves to blocked %s", ErrInvalidCallbackURL, host, ip)
		}
	}
	return nil
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/callback/... -run TestValidator -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/callback/urlguard.go internal/callback/urlguard_test.go
git commit -m "feat(callback): SSRF url guard"
```

---

### Task 5.3: Apply URL guard in handlers

**Files:**
- Modify: `internal/api/server.go` (add `CallbackGuard` interface + Deps field, plumb into handlers)
- Modify: `internal/api/handler_generation.go` (factory now takes guard, validates `X-Callback-Url`)
- Modify: `internal/api/handler_edit.go` (factory now takes guard, validates `X-Callback-Url`)
- Modify: `internal/api/handler_generation_test.go` (pass stub guard, add reject test)
- Modify: `internal/api/handler_edit_test.go` (pass stub guard, add reject test)

- [ ] **Step 1: Write the failing test**

Replace `internal/api/handler_generation_test.go` with:

```go
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

type stubGuard struct {
	err error
	got string
}

func (g *stubGuard) Validate(rawURL string) error {
	g.got = rawURL
	return g.err
}

func TestGenerationHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_x", Status: task.StatusPending}}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc, guard))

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
	if svc.gotReq.APIKeyID != 7 {
		t.Errorf("api key id not propagated: %+v", svc.gotReq)
	}
	if svc.gotReq.Type != task.TypeGeneration {
		t.Errorf("type wrong: %v", svc.gotReq.Type)
	}
	if guard.got != "https://hook.example.com/cb" {
		t.Errorf("guard not invoked: got=%q", guard.got)
	}
}

func TestGenerationHandler_ValidationErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc, guard))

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

func TestGenerationHandler_RejectsInvalidCallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_x", Status: task.StatusPending}}
	guard := &stubGuard{err: errors.New("nope")}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc, guard))

	body, _ := json.Marshal(map[string]any{
		"model": "gpt-image-2", "prompt": "hi", "n": 1, "size": "1024x1024",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Callback-Url", "http://10.0.0.5/cb")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_callback_url") {
		t.Fatalf("body should mention invalid_callback_url: %s", w.Body.String())
	}
	if guard.got != "http://10.0.0.5/cb" {
		t.Fatalf("guard not invoked: %q", guard.got)
	}
}
```

Replace `internal/api/handler_edit_test.go` with:

```go
package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

// pngBytes is a minimal valid PNG (1x1 transparent) so http.DetectContentType
// returns "image/png". The IHDR + IDAT + IEND layout is intentionally minimal.
var pngBytes = []byte{
	0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
	0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
	0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
	0x08, 0x06, 0x00, 0x00, 0x00, 0x1F, 0x15, 0xC4,
	0x89, 0x00, 0x00, 0x00, 0x0A, 0x49, 0x44, 0x41,
	0x54, 0x78, 0x9C, 0x63, 0x00, 0x01, 0x00, 0x00,
	0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00,
	0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE,
	0x42, 0x60, 0x82,
}

func writeImagePart(t *testing.T, mw *multipart.Writer, field, filename, ct string, data []byte) {
	t.Helper()
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="`+field+`"; filename="`+filename+`"`)
	h.Set("Content-Type", ct)
	pw, err := mw.CreatePart(h)
	if err != nil {
		t.Fatalf("create part: %v", err)
	}
	if _, err := pw.Write(data); err != nil {
		t.Fatalf("write part: %v", err)
	}
}

func TestEditHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_e", Status: task.StatusPending}}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("model", "gpt-image-2"); err != nil {
		t.Fatalf("model: %v", err)
	}
	if err := mw.WriteField("prompt", "make it shiny"); err != nil {
		t.Fatalf("prompt: %v", err)
	}
	if err := mw.WriteField("n", "1"); err != nil {
		t.Fatalf("n: %v", err)
	}
	if err := mw.WriteField("size", "1024x1024"); err != nil {
		t.Fatalf("size: %v", err)
	}
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	writeImagePart(t, mw, "mask", "m.png", "image/png", pngBytes)
	if err := mw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Callback-Url", "https://hook.example.com/cb")
	req.Header.Set("X-Callback-Secret", "shh")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != 202 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"task_id":"img_e"`) {
		t.Fatalf("body=%s", w.Body.String())
	}
	if svc.gotReq.Type != task.TypeEdit {
		t.Errorf("type wrong: %v", svc.gotReq.Type)
	}
	if svc.gotReq.APIKeyID != 11 {
		t.Errorf("api key id not propagated: %+v", svc.gotReq)
	}
	if svc.gotReq.CallbackURL != "https://hook.example.com/cb" || svc.gotReq.CallbackSecret != "shh" {
		t.Errorf("callback not propagated: %+v", svc.gotReq)
	}
	if guard.got != "https://hook.example.com/cb" {
		t.Errorf("guard not invoked: got=%q", guard.got)
	}

	var got map[string]any
	if err := json.Unmarshal(svc.gotReq.RequestPayload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	images, ok := got["images"].([]any)
	if !ok || len(images) != 1 {
		t.Fatalf("images = %v", got["images"])
	}
	decoded, err := base64.StdEncoding.DecodeString(images[0].(string))
	if err != nil {
		t.Fatalf("b64 decode: %v", err)
	}
	if !bytes.Equal(decoded, pngBytes) {
		t.Fatalf("image bytes round-trip mismatch")
	}
	if got["mask"].(string) == "" {
		t.Errorf("mask missing in payload")
	}
	if mimes, _ := got["image_mimes"].([]any); len(mimes) != 1 || mimes[0].(string) != "image/png" {
		t.Errorf("image_mimes = %v", got["image_mimes"])
	}
	if got["mask_mime"].(string) != "image/png" {
		t.Errorf("mask_mime = %v", got["mask_mime"])
	}
}

func TestEditHandler_RejectsMissingPrompt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("model", "gpt-image-2")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_prompt") {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestEditHandler_RejectsBadMime(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("prompt", "x")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.txt", "text/plain", []byte("not an image"))
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_image_type") {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestEditHandler_RejectsInvalidCallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_e", Status: task.StatusPending}}
	guard := &stubGuard{err: errors.New("nope")}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("prompt", "x")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Callback-Url", "http://192.168.1.1/cb")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_callback_url") {
		t.Fatalf("body should mention invalid_callback_url: %s", w.Body.String())
	}
	if guard.got != "http://192.168.1.1/cb" {
		t.Fatalf("guard not invoked: %q", guard.got)
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/api/... -run "TestGenerationHandler|TestEditHandler" -count=1`
Expected: FAIL — `GenerationHandler` and `EditHandler` only take one argument, `stubGuard` undefined uses, signature mismatch.

- [ ] **Step 3: Implement updated handlers + server wiring**

Replace `internal/api/server.go` with:

```go
package api

import (
	"context"
	"io"
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/ratelimit"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type FileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type LocalFiles interface {
	Open(path string) (io.ReadCloser, error)
}

// CallbackGuard validates a user-supplied callback URL before we accept the
// task. Implementations must reject SSRF-prone URLs (loopback, private,
// link-local) and any non-http/https schemes.
type CallbackGuard interface {
	Validate(rawURL string) error
}

type Deps struct {
	Registry      *prometheus.Registry
	Metrics       *metrics.Metrics
	APIKeys       APIKeyFinder
	RateLimiter   *ratelimit.Limiter
	TaskService   TaskService
	Files         FileFinder
	LocalFiles    LocalFiles
	CallbackGuard CallbackGuard
}

func NewServer(d Deps) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	r.GET("/metrics", gin.WrapH(metrics.Handler(d.Registry)))

	if d.APIKeys != nil && d.RateLimiter != nil && d.TaskService != nil {
		v1 := r.Group("/v1", AuthMiddleware(d.APIKeys), RateLimitMiddleware(d.RateLimiter))
		v1.POST("/images/generations", GenerationHandler(d.TaskService, d.CallbackGuard))
		v1.POST("/images/edits", EditHandler(d.TaskService, d.CallbackGuard))
		v1.GET("/tasks/:task_id", TaskHandler(d.TaskService))
		if d.Files != nil && d.LocalFiles != nil {
			v1.GET("/files/:file_id", FileHandler(d.Files, d.LocalFiles))
		}
	}

	return r
}
```

Replace `internal/api/handler_generation.go` with:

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

func GenerationHandler(svc TaskService, guard CallbackGuard) gin.HandlerFunc {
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
		callbackURL := c.GetHeader("X-Callback-Url")
		if callbackURL != "" && guard != nil {
			if err := guard.Validate(callbackURL); err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_callback_url", "callback url is not allowed: "+err.Error(), "X-Callback-Url"))
				return
			}
		}
		k, _ := APIKeyFromContext(c)
		raw, _ := json.Marshal(body)

		t, err := svc.CreateTask(c.Request.Context(), task.CreateRequest{
			APIKeyID:       k.ID,
			Type:           task.TypeGeneration,
			RequestPayload: raw,
			CallbackURL:    callbackURL,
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

Replace `internal/api/handler_edit.go` with:

```go
package api

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

const (
	editMaxImages       = 10
	editMaxBytesPerFile = 10 << 20 // 10 MiB
	editMaxMemory       = 64 << 20 // 64 MiB
)

var allowedEditMIMEs = map[string]struct{}{
	"image/png":  {},
	"image/jpeg": {},
	"image/webp": {},
}

func EditHandler(svc TaskService, guard CallbackGuard) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := c.Request.ParseMultipartForm(editMaxMemory); err != nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed multipart body.", ""))
			return
		}
		form := c.Request.MultipartForm
		if form == nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed multipart body.", ""))
			return
		}

		prompt := c.PostForm("prompt")
		if prompt == "" {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is required.", "prompt"))
			return
		}
		if len(prompt) > 4000 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is too long.", "prompt"))
			return
		}

		n := 1
		if v := c.PostForm("n"); v != "" {
			parsed, err := strconv.Atoi(v)
			if err != nil || parsed < 1 || parsed > 10 {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_n", "n must be in [1,10].", "n"))
				return
			}
			n = parsed
		}

		size := c.PostForm("size")
		if size == "" {
			size = "1024x1024"
		}
		if _, ok := allowedSizes[size]; !ok {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_size", "size not supported.", "size"))
			return
		}

		files := form.File["image"]
		if len(files) == 0 || len(files) > editMaxImages {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "image must contain 1-10 files.", "image"))
			return
		}

		imageBytes := make([][]byte, 0, len(files))
		imageMIMEs := make([]string, 0, len(files))
		for _, fh := range files {
			if fh.Size > editMaxBytesPerFile {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "image exceeds 10MB.", "image"))
				return
			}
			f, err := fh.Open()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "failed to open image.", "image"))
				return
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "failed to read image.", "image"))
				return
			}
			head := data
			if len(head) > 512 {
				head = head[:512]
			}
			sniffed := http.DetectContentType(head)
			if _, ok := allowedEditMIMEs[sniffed]; !ok {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image_type", "image content-type not supported.", "image"))
				return
			}
			declared := fh.Header.Get("Content-Type")
			if declared != "" && declared != sniffed {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image_type", "image content-type mismatches actual bytes.", "image"))
				return
			}
			imageBytes = append(imageBytes, data)
			imageMIMEs = append(imageMIMEs, sniffed)
		}

		var maskB64 string
		var maskMIME string
		if maskFiles := form.File["mask"]; len(maskFiles) > 0 {
			mh := maskFiles[0]
			if mh.Size > editMaxBytesPerFile {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "mask exceeds 10MB.", "mask"))
				return
			}
			f, err := mh.Open()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "failed to open mask.", "mask"))
				return
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "failed to read mask.", "mask"))
				return
			}
			head := data
			if len(head) > 512 {
				head = head[:512]
			}
			sniffed := http.DetectContentType(head)
			if _, ok := allowedEditMIMEs[sniffed]; !ok {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask_type", "mask content-type not supported.", "mask"))
				return
			}
			declared := mh.Header.Get("Content-Type")
			if declared != "" && declared != sniffed {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask_type", "mask content-type mismatches actual bytes.", "mask"))
				return
			}
			maskB64 = base64.StdEncoding.EncodeToString(data)
			maskMIME = sniffed
		}

		callbackURL := c.GetHeader("X-Callback-Url")
		if callbackURL != "" && guard != nil {
			if err := guard.Validate(callbackURL); err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_callback_url", "callback url is not allowed: "+err.Error(), "X-Callback-Url"))
				return
			}
		}

		b64Images := make([]string, 0, len(imageBytes))
		for _, b := range imageBytes {
			b64Images = append(b64Images, base64.StdEncoding.EncodeToString(b))
		}

		payload := map[string]any{
			"model":         c.PostForm("model"),
			"prompt":        prompt,
			"n":             n,
			"size":          size,
			"quality":       c.PostForm("quality"),
			"background":    c.PostForm("background"),
			"output_format": c.PostForm("output_format"),
			"images":        b64Images,
			"image_mimes":   imageMIMEs,
			"mask":          maskB64,
			"mask_mime":     maskMIME,
		}
		raw, _ := json.Marshal(payload)

		k, _ := APIKeyFromContext(c)
		t, err := svc.CreateTask(c.Request.Context(), task.CreateRequest{
			APIKeyID:       k.ID,
			Type:           task.TypeEdit,
			RequestPayload: raw,
			CallbackURL:    callbackURL,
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

Run: `go test ./internal/api/... -run "TestGenerationHandler|TestEditHandler" -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/api/server.go internal/api/handler_generation.go internal/api/handler_edit.go internal/api/handler_generation_test.go internal/api/handler_edit_test.go
git commit -m "feat(api): plumb callback url guard into generation+edit handlers"
```

---

### Task 5.4: Processor enqueues callback on terminal state

**Files:**
- Modify: `internal/worker/processor.go` (add `CallbackEnq` field + `CallbackEnqueuer` interface; trigger enqueue on terminal state)
- Modify: `internal/worker/processor_test.go` (add `TestProcessor_EnqueuesCallback` covering success path, failure path, and missing-callback opt-out)

- [ ] **Step 1: Write the failing test**

Append to `internal/worker/processor_test.go`:

```go
type fakeCallbackEnq struct {
	calls []string
	err   error
}

func (f *fakeCallbackEnq) Publish(_ context.Context, taskID string) (string, error) {
	f.calls = append(f.calls, taskID)
	return "1-0", f.err
}

func TestProcessor_EnqueuesCallback(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1, "size": "1024x1024"})

	t.Run("success path enqueues", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_ok", Type: task.TypeGeneration, RequestPayload: body, CallbackURL: "https://hook.example.com/cb"}
		tr := &fakeTaskRepo{get: tk}
		fr := &fakeFileRepo{}
		st := &fakeStore{}
		up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{[]byte("X")}}}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{}
		p := newProcessor(t, tr, fr, st, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("process: %v", err)
		}
		if len(enq.calls) != 1 || enq.calls[0] != string(tk.ID) {
			t.Fatalf("expected 1 enqueue with %s, got %v", tk.ID, enq.calls)
		}
	})

	t.Run("failure path also enqueues", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_fail", Type: task.TypeGeneration, RequestPayload: body, CallbackURL: "https://hook.example.com/cb"}
		tr := &fakeTaskRepo{get: tk}
		up := &fakeUpstream{err: wrap4xx()}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{}
		p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("process: %v", err)
		}
		if len(enq.calls) != 1 || enq.calls[0] != string(tk.ID) {
			t.Fatalf("expected 1 enqueue on failure, got %v", enq.calls)
		}
	})

	t.Run("no callback url means no enqueue", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_none", Type: task.TypeGeneration, RequestPayload: body}
		tr := &fakeTaskRepo{get: tk}
		fr := &fakeFileRepo{}
		st := &fakeStore{}
		up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{[]byte("X")}}}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{}
		p := newProcessor(t, tr, fr, st, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("process: %v", err)
		}
		if len(enq.calls) != 0 {
			t.Fatalf("expected no enqueue, got %v", enq.calls)
		}
	})

	t.Run("publish error is swallowed", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_pub_err", Type: task.TypeGeneration, RequestPayload: body, CallbackURL: "https://hook.example.com/cb"}
		tr := &fakeTaskRepo{get: tk}
		fr := &fakeFileRepo{}
		st := &fakeStore{}
		up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{[]byte("X")}}}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{err: errors.New("redis down")}
		p := newProcessor(t, tr, fr, st, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("publish error must be swallowed, got %v", err)
		}
		if len(enq.calls) != 1 {
			t.Fatalf("expected 1 enqueue attempt, got %v", enq.calls)
		}
	})
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/worker/... -run TestProcessor_EnqueuesCallback -count=1`
Expected: FAIL — `Processor.CallbackEnq` undefined.

- [ ] **Step 3: Implement `internal/worker/processor.go`**

Replace the body of `internal/worker/processor.go` with:

```go
package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type taskRepo interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
	UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error
	UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error
	UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error
}

type fileRepo interface {
	Insert(ctx context.Context, f *mysqlrepo.File) error
}

type localStore interface {
	Save(ctx context.Context, fileID task.FileID, ext string, content io.Reader) (string, int64, error)
}

type upstreamClient interface {
	Generate(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error)
	Edit(ctx context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error)
}

type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realClock struct{}

func (realClock) Now() time.Time        { return time.Now() }
func (realClock) Sleep(d time.Duration) { time.Sleep(d) }

// CallbackEnqueuer is the subset of queue.Producer used to publish a callback
// job on the dedicated callback stream. Implemented by *queue.Producer.
type CallbackEnqueuer interface {
	Publish(ctx context.Context, taskID string) (string, error)
}

type Processor struct {
	Tasks         taskRepo
	Files         fileRepo
	Store         localStore
	Upstream      upstreamClient
	Clock         Clock
	FileURLPrefix string
	MaxRetries    int
	Backoffs      []time.Duration
	CallbackEnq   CallbackEnqueuer
}

func NewProcessor(tasks taskRepo, files fileRepo, store localStore, up upstreamClient, fileURLPrefix string) *Processor {
	return &Processor{
		Tasks:         tasks,
		Files:         files,
		Store:         store,
		Upstream:      up,
		Clock:         realClock{},
		FileURLPrefix: fileURLPrefix,
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

type editPayload struct {
	Model        string   `json:"model"`
	Prompt       string   `json:"prompt"`
	N            int      `json:"n"`
	Size         string   `json:"size,omitempty"`
	Quality      string   `json:"quality,omitempty"`
	Background   string   `json:"background,omitempty"`
	OutputFormat string   `json:"output_format,omitempty"`
	Images       []string `json:"images"`
	ImageMimes   []string `json:"image_mimes"`
	Mask         string   `json:"mask,omitempty"`
	MaskMime     string   `json:"mask_mime,omitempty"`
}

func (p *Processor) Process(ctx context.Context, id task.TaskID) error {
	t, err := p.Tasks.GetByID(ctx, id)
	if err != nil {
		return fmt.Errorf("get task: %w", err)
	}
	if err := p.Tasks.UpdateRunning(ctx, t.ID, p.Clock.Now()); err != nil {
		return fmt.Errorf("mark running: %w", err)
	}
	var procErr error
	switch t.Type {
	case task.TypeEdit:
		procErr = p.processEdit(ctx, t)
	default:
		procErr = p.processGeneration(ctx, t)
	}
	// Terminal state reached when procErr == nil. Phase 5 callbacks: enqueue
	// here so the dedicated callback worker can pick it up. Publish failures
	// are logged-and-ignored — durability is owned by MySQL terminal state,
	// the callback queue is reapable independently.
	if procErr == nil && t.CallbackURL != "" && p.CallbackEnq != nil {
		if _, err := p.CallbackEnq.Publish(ctx, string(t.ID)); err != nil {
			// best-effort; intentionally swallowed
			_ = err
		}
	}
	return procErr
}

func (p *Processor) processGeneration(ctx context.Context, t *task.Task) error {
	var req upstream.GenerateRequest
	if err := json.Unmarshal(t.RequestPayload, &req); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if req.N == 0 {
		req.N = 1
	}

	resp, err := p.callWithRetry(ctx, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	return p.persistResult(ctx, t.ID, req.OutputFormat, resp)
}

func (p *Processor) processEdit(ctx context.Context, t *task.Task) error {
	var ep editPayload
	if err := json.Unmarshal(t.RequestPayload, &ep); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if ep.N == 0 {
		ep.N = 1
	}
	images := make([][]byte, 0, len(ep.Images))
	for i, b64 := range ep.Images {
		decoded, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "invalid_request_error", "code": "invalid_request",
					"message": fmt.Sprintf("decode image #%d: %s", i, err.Error()),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		images = append(images, decoded)
	}
	var mask []byte
	if ep.Mask != "" {
		decoded, err := base64.StdEncoding.DecodeString(ep.Mask)
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "invalid_request_error", "code": "invalid_request",
					"message": "decode mask: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		mask = decoded
	}

	req := upstream.EditRequest{
		Model: ep.Model, Prompt: ep.Prompt, N: ep.N, Size: ep.Size,
		Quality: ep.Quality, Background: ep.Background, OutputFormat: ep.OutputFormat,
		Images: images, ImageMimes: ep.ImageMimes, Mask: mask, MaskMime: ep.MaskMime,
	}
	resp, err := p.callEditWithRetry(ctx, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	return p.persistResult(ctx, t.ID, ep.OutputFormat, resp)
}

func (p *Processor) persistResult(ctx context.Context, taskID task.TaskID, outputFormat string, resp *upstream.GenerateResponse) error {
	data := make([]map[string]any, 0, len(resp.Images))
	for i, img := range resp.Images {
		fid := task.NewFileID()
		ext := pickExt(outputFormat)
		path, size, err := p.Store.Save(ctx, fid, ext, bytesReader(img))
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to persist image: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, taskID, body, p.Clock.Now())
			return nil
		}
		if err := p.Files.Insert(ctx, &mysqlrepo.File{
			FileID:      fid,
			TaskID:      taskID,
			IndexInTask: i,
			LocalPath:   path,
			MimeType:    mimeFor(ext),
			SizeBytes:   size,
			CreatedAt:   p.Clock.Now(),
		}); err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to record file: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, taskID, body, p.Clock.Now())
			return nil
		}
		data = append(data, map[string]any{"url": p.FileURLPrefix + "/" + string(fid)})
	}
	resultJSON, _ := json.Marshal(map[string]any{
		"created": resp.Created,
		"data":    data,
	})
	return p.Tasks.UpdateSuccess(ctx, taskID, resultJSON, p.Clock.Now())
}

func (p *Processor) callWithRetry(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		resp, err := p.Upstream.Generate(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func (p *Processor) callEditWithRetry(ctx context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		resp, err := p.Upstream.Edit(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func buildErrorPayload(err error) []byte {
	typeStr := "server_error"
	code := "upstream_error"
	if errors.Is(err, upstream.Err4xx) {
		typeStr = "invalid_request_error"
	}
	if errors.Is(err, upstream.ErrTimeout) {
		code = "upstream_timeout"
	}
	body, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"type":    typeStr,
			"code":    code,
			"message": err.Error(),
		},
	})
	return body
}

func pickExt(out string) string {
	switch out {
	case "jpeg", "jpg":
		return "jpg"
	case "webp":
		return "webp"
	default:
		return "png"
	}
}

func mimeFor(ext string) string {
	switch ext {
	case "jpg":
		return "image/jpeg"
	case "webp":
		return "image/webp"
	default:
		return "image/png"
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/worker/... -run TestProcessor -count=1 -v`
Expected: PASS (existing tests + new TestProcessor_EnqueuesCallback subtests).

- [ ] **Step 5: Commit**

```sh
git add internal/worker/processor.go internal/worker/processor_test.go
git commit -m "feat(worker): enqueue callback job on terminal state"
```

---

### Task 5.5: Callback HTTP sender

**Files:**
- Create: `internal/callback/sender.go` (fetches the task, builds the same async envelope the GET endpoint returns, signs, POSTs with retries)
- Create: `internal/callback/sender_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/callback/sender_test.go`:

```go
package callback

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

type stubFinder struct {
	t   *task.Task
	err error
}

func (s *stubFinder) GetByID(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return s.t, s.err
}

type fakeSenderClock struct {
	now    time.Time
	Sleeps []time.Duration
}

func (c *fakeSenderClock) Now() time.Time { return c.now }
func (c *fakeSenderClock) Sleep(d time.Duration) {
	c.Sleeps = append(c.Sleeps, d)
	c.now = c.now.Add(d)
}

func newSenderForTest(t *testing.T, finder TaskFinder, url string) (*Sender, *fakeSenderClock) {
	t.Helper()
	clk := &fakeSenderClock{now: time.Unix(1748428800, 0)}
	s := &Sender{
		Tasks:    finder,
		Client:   &http.Client{Timeout: 5 * time.Second},
		Backoffs: []time.Duration{1 * time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute},
		Clock:    clk,
	}
	_ = url
	return s, clk
}

func TestSender_Send_Success_OneRequestSignedBody(t *testing.T) {
	var (
		gotSig    string
		gotBody   []byte
		callCount int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&callCount, 1)
		gotSig = r.Header.Get("X-Signature")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_ok",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{"created":1,"data":[{"url":"https://h/v1/files/img_x"}]}`),
		CallbackURL:   srv.URL,
		CallbackSecret: "topsecret",
	}
	s, _ := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&callCount); got != 1 {
		t.Fatalf("expected 1 request, got %d", got)
	}
	if !strings.Contains(string(gotBody), `"task_id":"img_ok"`) {
		t.Fatalf("body missing task_id: %s", gotBody)
	}
	if gotSig == "" {
		t.Fatalf("X-Signature header missing")
	}
	mac := hmac.New(sha256.New, []byte("topsecret"))
	mac.Write(gotBody)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSig != want {
		t.Fatalf("signature mismatch:\n got %q\nwant %q", gotSig, want)
	}
}

func TestSender_Send_RetriesOn500ThenSucceeds(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_retry",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{"created":1,"data":[]}`),
		CallbackURL:   srv.URL,
	}
	s, clk := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("expected 3 requests, got %d", got)
	}
	if len(clk.Sleeps) != 2 {
		t.Fatalf("expected 2 sleeps, got %v", clk.Sleeps)
	}
	if clk.Sleeps[0] != 1*time.Second || clk.Sleeps[1] != 5*time.Second {
		t.Fatalf("sleep schedule = %v want [1s 5s]", clk.Sleeps)
	}
}

func TestSender_Send_GivesUpAfterAllRetriesAndSwallows(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_dead",
		Status:        task.StatusFailed,
		CreatedAt:     time.Unix(1748428800, 0),
		ErrorPayload:  []byte(`{"error":{"type":"server_error","code":"upstream_error","message":"x"}}`),
		CallbackURL:   srv.URL,
	}
	s, clk := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send must return nil so consumer XACKs: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != int32(len(s.Backoffs)+1) {
		t.Fatalf("expected %d attempts, got %d", len(s.Backoffs)+1, got)
	}
	if len(clk.Sleeps) != len(s.Backoffs) {
		t.Fatalf("expected %d sleeps, got %d", len(s.Backoffs), len(clk.Sleeps))
	}
}

func TestSender_Send_NoSecretMeansNoSignatureHeader(t *testing.T) {
	gotSig := "x"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Signature")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tk := &task.Task{
		ID:            "img_unsigned",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: []byte(`{"created":1,"data":[]}`),
		CallbackURL:   srv.URL,
	}
	s, _ := newSenderForTest(t, &stubFinder{t: tk}, srv.URL)

	if err := s.Send(context.Background(), string(tk.ID)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if gotSig != "" {
		t.Fatalf("expected empty X-Signature, got %q", gotSig)
	}
}

func TestNewSender_AppliesDefaults(t *testing.T) {
	s := NewSender(&stubFinder{}, &http.Client{Timeout: time.Second})
	if len(s.Backoffs) != 5 {
		t.Fatalf("default backoffs len = %d", len(s.Backoffs))
	}
	want := []time.Duration{1 * time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}
	for i, d := range want {
		if s.Backoffs[i] != d {
			t.Fatalf("Backoffs[%d] = %v want %v", i, s.Backoffs[i], d)
		}
	}
	if s.Clock == nil {
		t.Fatal("Clock must default to non-nil")
	}
}
```

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/callback/... -run TestSender -count=1`
Expected: FAIL — `Sender`, `TaskFinder`, `Clock`, `NewSender` undefined.

- [ ] **Step 3: Implement `internal/callback/sender.go`**

```go
package callback

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

// TaskFinder is the read-only subset of the MySQL task repo the sender needs.
type TaskFinder interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
}

// Clock is injected so tests don't actually sleep between retries.
type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realSenderClock struct{}

func (realSenderClock) Now() time.Time        { return time.Now() }
func (realSenderClock) Sleep(d time.Duration) { time.Sleep(d) }

// DefaultBackoffs is the spec-mandated retry schedule for callback POSTs.
var DefaultBackoffs = []time.Duration{
	1 * time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
}

// Sender posts terminal task envelopes to user-provided callback URLs.
// Each POST is signed (when a secret is present) and retried per Backoffs.
type Sender struct {
	Tasks    TaskFinder
	Client   *http.Client
	Backoffs []time.Duration
	Clock    Clock
}

// NewSender returns a Sender with the spec defaults applied. If client is
// nil, a 10s-timeout client is substituted.
func NewSender(tasks TaskFinder, client *http.Client) *Sender {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &Sender{
		Tasks:    tasks,
		Client:   client,
		Backoffs: append([]time.Duration(nil), DefaultBackoffs...),
		Clock:    realSenderClock{},
	}
}

// buildEnvelope mirrors internal/api.wrapEnvelope so the callback body is
// byte-equivalent to GET /v1/tasks/:id. We deliberately do NOT import the api
// package to keep callback independent of HTTP concerns.
func buildEnvelope(t *task.Task) []byte {
	var payload []byte
	switch {
	case len(t.ResultPayload) > 0:
		payload = t.ResultPayload
	case len(t.ErrorPayload) > 0:
		payload = t.ErrorPayload
	}
	merged := map[string]any{}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &merged)
	}
	merged["task_id"] = t.ID
	merged["status"] = t.Status
	merged["created"] = t.CreatedAt.Unix()
	if _, ok := merged["data"]; !ok && len(t.ErrorPayload) == 0 {
		merged["data"] = []any{}
	}
	out, err := json.Marshal(merged)
	if err != nil {
		fallback, _ := json.Marshal(map[string]any{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
		return fallback
	}
	return out
}

// Send fetches the task, builds the async envelope, signs the body, then POSTs
// to t.CallbackURL with up to len(Backoffs)+1 attempts. Network errors and 5xx
// responses are retried on the configured schedule. 2xx stops immediately.
// Send always returns nil after the final attempt so the queue consumer XACKs
// — durability of the terminal state lives in MySQL, not in the callback PEL.
func (s *Sender) Send(ctx context.Context, taskID string) error {
	if s.Clock == nil {
		s.Clock = realSenderClock{}
	}
	if len(s.Backoffs) == 0 {
		s.Backoffs = append([]time.Duration(nil), DefaultBackoffs...)
	}
	if s.Client == nil {
		s.Client = &http.Client{Timeout: 10 * time.Second}
	}

	t, err := s.Tasks.GetByID(ctx, task.TaskID(taskID))
	if err != nil {
		// Cannot rebuild the envelope — there's nothing useful to retry.
		return nil
	}
	if t.CallbackURL == "" {
		return nil
	}
	body := buildEnvelope(t)
	sig := Sign(t.CallbackSecret, body)

	attempts := len(s.Backoffs) + 1
	for i := 0; i < attempts; i++ {
		ok, retriable := s.attempt(ctx, t.CallbackURL, body, sig)
		if ok {
			return nil
		}
		if !retriable {
			return nil
		}
		if i >= len(s.Backoffs) {
			break
		}
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		s.Clock.Sleep(s.Backoffs[i])
	}
	return nil
}

// attempt returns (ok, retriable). ok=true means a 2xx response. retriable
// is true for transport errors and 5xx; false for 4xx (we don't keep hammering
// a broken endpoint that's actively rejecting).
func (s *Sender) attempt(ctx context.Context, url string, body []byte, sig string) (bool, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return false, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "image-2-callback/1.0")
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		return false, true
	}
	defer resp.Body.Close()
	// Drain the body so connections can be reused.
	_, _ = bytes.NewBuffer(nil).ReadFrom(resp.Body)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return true, false
	}
	if resp.StatusCode >= 500 {
		return false, true
	}
	// 3xx/4xx: don't retry, but log via returned err shape if needed.
	_ = fmt.Sprintf // keep fmt imported for future structured logging
	return false, false
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./internal/callback/... -run TestSender -count=1 -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```sh
git add internal/callback/sender.go internal/callback/sender_test.go
git commit -m "feat(callback): http sender with signed body and retries"
```

---

### Task 5.6: Wire Phase 5 + verify + tag

**Files:**
- Modify: `internal/config/config.go` (add `Callback CallbackConfig` with `PoolSize int`)
- Modify: `internal/config/config_test.go` (extend YAML fixture + assert PoolSize)
- Modify: `cmd/server/main.go` (build callback producer/consumer/sender, plumb guard into api.Deps, add graceful shutdown for callback context)

- [ ] **Step 1: Write the failing test**

Replace `internal/config/config_test.go` with:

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
  api_key: ""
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

- [ ] **Step 2: Run to verify red**

Run: `go test ./internal/config/... -run TestLoad -count=1`
Expected: FAIL — `cfg.Callback.PoolSize` undefined (no `Callback` field on `Config`).

- [ ] **Step 3: Implement config + main wiring**

Replace `internal/config/config.go` with:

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
	Callback CallbackConfig `mapstructure:"callback"`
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

// CallbackConfig controls the pool of workers that POST callbacks back to
// user-supplied URLs.
type CallbackConfig struct {
	PoolSize int `mapstructure:"pool_size"`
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

Replace `cmd/server/main.go` with:

```go
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/baixuejie/image-2/internal/api"
	"github.com/baixuejie/image-2/internal/callback"
	"github.com/baixuejie/image-2/internal/config"
	applog "github.com/baixuejie/image-2/internal/log"
	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/queue"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/baixuejie/image-2/internal/storage/localfile"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
	"github.com/baixuejie/image-2/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const (
	mainStream     = "image:queue"
	mainGroup      = "workers"
	callbackStream = "image:callback:queue"
	callbackGroup  = "callback-workers"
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
	fileRepo := mysqlrepo.NewFileRepo(db)
	limiter := ratelimit.New(rdb)
	producer := queue.NewProducer(rdb, mainStream)
	svc := task.NewService(taskRepo, producer)
	store := localfile.New(cfg.Storage.Local.BaseDir)
	upClient := upstream.New(cfg.Upstream.BaseURL, cfg.Upstream.APIKey, cfg.Worker.UpstreamTimeout)
	processor := worker.NewProcessor(taskRepo, fileRepo, store, upClient, cfg.Storage.Local.FileURLPrefix)

	callbackProducer := queue.NewProducer(rdb, callbackStream)
	processor.CallbackEnq = callbackProducer

	callbackGuard := callback.NewValidator()
	callbackSender := callback.NewSender(taskRepo, &http.Client{Timeout: 10 * time.Second})

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	handler := api.NewServer(api.Deps{
		Registry:      reg,
		Metrics:       m,
		APIKeys:       apiKeyRepo,
		RateLimiter:   limiter,
		TaskService:   svc,
		Files:         fileRepo,
		LocalFiles:    store,
		CallbackGuard: callbackGuard,
	})

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	retryMax := cfg.Worker.RetryMax
	if retryMax <= 0 {
		retryMax = 3
	}

	bootReaper := queue.NewReaper(rdb, mainStream, mainGroup, "boot-recover", 0)
	bootHandler := worker.ReaperHandler(taskRepo, rdb, producer, mainStream, mainGroup, retryMax)
	bootCtx, bootCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := worker.BootRecover(bootCtx, rdb, taskRepo, producer, bootReaper, mainStream, mainGroup, time.Now().Add(-24*time.Hour), bootHandler); err != nil {
		logger.Error("boot recover", zap.Error(err))
	}
	bootCancel()

	poolCtx, poolCancel := context.WithCancel(context.Background())
	defer poolCancel()
	pool := worker.NewPool(cfg.Worker.PoolSize, func() worker.Consumer {
		return queue.NewConsumer(rdb, mainStream, mainGroup)
	}, func(ctx context.Context, taskID string) error {
		return processor.Process(ctx, task.TaskID(taskID))
	})
	go func() {
		logger.Info("worker pool starting", zap.Int("size", cfg.Worker.PoolSize))
		if err := pool.Start(poolCtx); err != nil {
			logger.Error("worker pool exited", zap.Error(err))
		}
	}()

	reaperCtx, reaperCancel := context.WithCancel(context.Background())
	defer reaperCancel()
	minIdle := cfg.Reaper.PELTimeout
	if minIdle <= 0 {
		minIdle = 15 * time.Minute
	}
	reaperInterval := cfg.Reaper.PELTimeout
	if reaperInterval <= 0 {
		reaperInterval = time.Minute
	}
	liveReaper := queue.NewReaper(rdb, mainStream, mainGroup, "reaper", minIdle)
	liveHandler := worker.ReaperHandler(taskRepo, rdb, producer, mainStream, mainGroup, retryMax)
	go func() {
		logger.Info("reaper starting", zap.Duration("interval", reaperInterval), zap.Duration("min_idle", minIdle))
		if err := liveReaper.Run(reaperCtx, reaperInterval, liveHandler); err != nil {
			logger.Error("reaper exited", zap.Error(err))
		}
	}()

	cbCtx, cbCancel := context.WithCancel(context.Background())
	defer cbCancel()
	cbPoolSize := cfg.Callback.PoolSize
	if cbPoolSize <= 0 {
		cbPoolSize = 4
	}
	cbConsumer := queue.NewConsumer(rdb, callbackStream, callbackGroup)
	if err := cbConsumer.EnsureGroup(cbCtx); err != nil {
		logger.Error("ensure callback group", zap.Error(err))
	}
	cbHandler := func(ctx context.Context, id string) error {
		return callbackSender.Send(ctx, id)
	}
	for i := 0; i < cbPoolSize; i++ {
		name := fmt.Sprintf("callback-%d", i)
		go func(consumerName string) {
			logger.Info("callback worker starting", zap.String("name", consumerName))
			if err := cbConsumer.Run(cbCtx, consumerName, cbHandler); err != nil {
				logger.Error("callback worker exited", zap.String("name", consumerName), zap.Error(err))
			}
		}(name)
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

	cbCancel()
	reaperCancel()
	poolCancel()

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

- [ ] **Step 4: Run tests**

Run: `go build ./...`
Expected: exits 0.

Run: `go test ./... -count=1`
Expected: PASS (mysql tests SKIP cleanly when `IMAGE2_TEST_MYSQL_DSN` is unset).

- [ ] **Step 5: Commit**

```sh
git add cmd/server/main.go internal/config/config.go internal/config/config_test.go
git commit -m "feat: wire callback worker + url guard for Phase 5"
git tag -a phase-5-callbacks -m "Phase 5: callbacks + SSRF + integration"
```

