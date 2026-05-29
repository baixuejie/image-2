//go:build integration

package integration

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/baixuejie/image-2/internal/api"
	"github.com/baixuejie/image-2/internal/callback"
	"github.com/baixuejie/image-2/internal/queue"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/baixuejie/image-2/internal/secret"
	"github.com/baixuejie/image-2/internal/storage/cachedtask"
	"github.com/baixuejie/image-2/internal/storage/localfile"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
	"github.com/baixuejie/image-2/internal/worker"
	"github.com/ory/dockertest/v3"
	"github.com/ory/dockertest/v3/docker"
	"github.com/redis/go-redis/v9"
)

// 1x1 transparent PNG, base64.
const tinyPNGBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="

type permissiveGuard struct{}

func (permissiveGuard) Validate(string) error { return nil }

type captureCallback struct {
	mu      sync.Mutex
	calls   int
	lastSig string
	lastBody []byte
}

func (c *captureCallback) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.calls++
		c.lastSig = r.Header.Get("X-Signature")
		c.lastBody = body
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}
}

func (c *captureCallback) snapshot() (int, string, []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls, c.lastSig, append([]byte(nil), c.lastBody...)
}

func TestE2E_GenerateThenCallbackThenDownload(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test skipped under -short")
	}
	pool, err := dockertest.NewPool("")
	if err != nil {
		t.Skipf("docker unavailable: %v", err)
	}
	if err := pool.Client.Ping(); err != nil {
		t.Skipf("docker daemon unreachable: %v", err)
	}
	pool.MaxWait = 90 * time.Second

	mysqlRes, err := pool.RunWithOptions(&dockertest.RunOptions{
		Repository: "mysql",
		Tag:        "8.0",
		Env: []string{
			"MYSQL_ROOT_PASSWORD=rootpass",
			"MYSQL_DATABASE=image2",
		},
		Cmd: []string{
			"--default-authentication-plugin=mysql_native_password",
			"--character-set-server=utf8mb4",
			"--collation-server=utf8mb4_unicode_ci",
		},
	}, func(c *docker.HostConfig) {
		c.AutoRemove = true
		c.RestartPolicy = docker.RestartPolicy{Name: "no"}
	})
	if err != nil {
		t.Fatalf("start mysql: %v", err)
	}
	t.Cleanup(func() { _ = pool.Purge(mysqlRes) })

	redisRes, err := pool.RunWithOptions(&dockertest.RunOptions{
		Repository: "redis",
		Tag:        "7-alpine",
	}, func(c *docker.HostConfig) {
		c.AutoRemove = true
		c.RestartPolicy = docker.RestartPolicy{Name: "no"}
	})
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() { _ = pool.Purge(redisRes) })

	mysqlDSN := fmt.Sprintf("root:rootpass@tcp(localhost:%s)/image2?parseTime=true&multiStatements=true",
		mysqlRes.GetPort("3306/tcp"))
	redisAddr := fmt.Sprintf("localhost:%s", redisRes.GetPort("6379/tcp"))

	var db *sql.DB
	if err := pool.Retry(func() error {
		var openErr error
		db, openErr = mysqlrepo.Open(mysqlDSN, 5, 5)
		if openErr != nil {
			return openErr
		}
		return db.Ping()
	}); err != nil {
		t.Fatalf("mysql not ready: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if err := mysqlrepo.MigrateUp(mysqlDSN, migrationsDir(t)); err != nil {
		t.Fatalf("migrate up: %v", err)
	}

	rdb, err := redisx.New(redisx.Config{Addr: redisAddr})
	if err != nil {
		t.Fatalf("redis client: %v", err)
	}
	if err := pool.Retry(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return rdb.Ping(ctx).Err()
	}); err != nil {
		t.Fatalf("redis not ready: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	const apiKey = "test-key-abc"
	insertAPIKey(t, db, apiKey)

	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/v1/images/generations") {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"created": 1748428800,
			"data":    []map[string]string{{"b64_json": tinyPNGBase64}},
			"usage":   map[string]any{"total_tokens": 42, "input_tokens": 10, "output_tokens": 32},
		})
	}))
	t.Cleanup(upstreamSrv.Close)

	cb := &captureCallback{}
	cbSrv := httptest.NewServer(cb.handler())
	t.Cleanup(cbSrv.Close)

	srv, shutdown := startServer(t, db, rdb, upstreamSrv.URL)
	t.Cleanup(shutdown)

	body := map[string]any{
		"model":           "gpt-image-2",
		"prompt":          "a small red square",
		"n":               1,
		"size":            "1024x1024",
		"response_format": "url",
		"callback_url":    cbSrv.URL,
		"callback_secret": "topsecret",
	}
	taskID := postCreate(t, srv, apiKey, body)

	successPayload := waitForSuccess(t, srv, apiKey, taskID, 30*time.Second)

	data, ok := successPayload["data"].([]any)
	if !ok || len(data) == 0 {
		t.Fatalf("expected data array in result, got %v", successPayload)
	}
	first, _ := data[0].(map[string]any)
	fileURL, _ := first["url"].(string)
	if fileURL == "" {
		t.Fatalf("missing url in data[0]: %v", first)
	}
	fetchFile(t, srv, apiKey, fileURL)

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if calls, _, _ := cb.snapshot(); calls > 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	calls, sig, gotBody := cb.snapshot()
	if calls == 0 {
		t.Fatalf("callback receiver was never called")
	}
	if sig == "" {
		t.Fatalf("callback X-Signature missing")
	}
	mac := hmac.New(sha256.New, []byte("topsecret"))
	mac.Write(gotBody)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if sig != want {
		t.Fatalf("callback signature mismatch:\n got %q\nwant %q\nbody=%s", sig, want, gotBody)
	}
	if !strings.Contains(string(gotBody), `"task_id":"`+taskID+`"`) {
		t.Fatalf("callback body missing task_id %q: %s", taskID, gotBody)
	}
}

func migrationsDir(t *testing.T) string {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	return filepath.ToSlash(filepath.Join(filepath.Dir(thisFile), "..", "..", "migrations"))
}

func insertAPIKey(t *testing.T, db *sql.DB, raw string) {
	t.Helper()
	sum := sha256.Sum256([]byte(raw))
	hash := hex.EncodeToString(sum[:])
	_, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES (?, ?, ?, ?, ?, NOW())`,
		hash, "integration", 9999, 9999, 1,
	)
	if err != nil {
		t.Fatalf("insert api key: %v", err)
	}
}

func startServer(t *testing.T, db *sql.DB, rdb *redis.Client, upstreamURL string) (*httptest.Server, func()) {
	t.Helper()
	apiKeyRepo := mysqlrepo.NewAPIKeyRepo(db, time.Minute)
	taskRepo := mysqlrepo.NewTaskRepo(db)
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = byte(i + 1)
	}
	sealer, err := secret.NewAESGCM(rawKey)
	if err != nil {
		t.Fatalf("aes-gcm sealer: %v", err)
	}
	taskRepo = taskRepo.WithSealer(sealer)
	fileRepo := mysqlrepo.NewFileRepo(db)
	limiter := ratelimit.New(rdb)

	const mainStream = "image:queue"
	const mainGroup = "workers"
	const callbackStream = "image:callback:queue"
	const callbackGroup = "callback-workers"

	producer := queue.NewProducer(rdb, mainStream)
	cachedTasks := cachedtask.New(taskRepo, rdb, cachedtask.DefaultTTL)
	svc := task.NewService(cachedTasks, producer)

	tmpDir := t.TempDir()
	store := localfile.New(tmpDir)
	upClient := upstream.New(upstreamURL, "fake-key", 10*time.Second)
	processor := worker.NewProcessor(cachedTasks, fileRepo, store, upClient, "/v1/files/")

	callbackProducer := queue.NewProducer(rdb, callbackStream)
	processor.CallbackEnq = callbackProducer

	callbackSender := callback.NewSender(taskRepo, &http.Client{Timeout: 5 * time.Second})
	callbackRetry := callback.NewRetryQueue(rdb)
	callbackSender.Retry = callbackRetry

	handler := api.NewServer(api.Deps{
		APIKeys:       apiKeyRepo,
		RateLimiter:   limiter,
		TaskService:   svc,
		TaskOwners:    cachedTasks,
		Files:         fileRepo,
		LocalFiles:    store,
		CallbackGuard: permissiveGuard{},
	})

	srv := httptest.NewServer(handler)

	poolCtx, poolCancel := context.WithCancel(context.Background())
	pool := worker.NewPool(2, func() worker.Consumer {
		c := queue.NewConsumer(rdb, mainStream, mainGroup)
		_ = c.EnsureGroup(poolCtx)
		return c
	}, func(ctx context.Context, taskID string) error {
		return processor.Process(ctx, task.TaskID(taskID))
	})
	go func() { _ = pool.Start(poolCtx) }()

	cbCtx, cbCancel := context.WithCancel(context.Background())
	cbConsumer := queue.NewConsumer(rdb, callbackStream, callbackGroup)
	_ = cbConsumer.EnsureGroup(cbCtx)
	cbHandler := func(ctx context.Context, fields map[string]any) error {
		id, _ := fields["task_id"].(string)
		return callbackSender.SendAttempt(ctx, id, 1)
	}
	go func() { _ = cbConsumer.RunWithFields(cbCtx, "callback-0", cbHandler) }()

	cbDispatcher := callback.NewDispatcher(callbackRetry, callbackProducer)
	cbDispatcher.Tick = 200 * time.Millisecond
	go func() { _ = cbDispatcher.Run(cbCtx) }()

	return srv, func() {
		cbCancel()
		poolCancel()
		srv.Close()
	}
}

func postCreate(t *testing.T, srv *httptest.Server, apiKey string, body map[string]any) string {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/images/generations", strings.NewReader(string(raw)))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusAccepted {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status=%d body=%s", resp.StatusCode, b)
	}
	var out struct {
		TaskID string `json:"task_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode create resp: %v", err)
	}
	if out.TaskID == "" {
		t.Fatalf("empty task_id in create response")
	}
	return out.TaskID
}

func waitForSuccess(t *testing.T, srv *httptest.Server, apiKey, taskID string, timeout time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/tasks/"+taskID, nil)
		req.Header.Set("Authorization", "Bearer "+apiKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		var payload map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		switch payload["status"] {
		case "success":
			return payload
		case "failed":
			t.Fatalf("task failed: %v", payload)
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("task %s did not reach success within %s", taskID, timeout)
	return nil
}

func fetchFile(t *testing.T, srv *httptest.Server, apiKey, fileURL string) {
	t.Helper()
	u, err := url.Parse(fileURL)
	if err != nil {
		t.Fatalf("parse file url: %v", err)
	}
	target := srv.URL + u.RequestURI()
	req, _ := http.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("fetch file: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("file fetch status=%d body=%s", resp.StatusCode, b)
	}
	body, _ := io.ReadAll(resp.Body)
	want, _ := base64.StdEncoding.DecodeString(tinyPNGBase64)
	if len(body) != len(want) {
		t.Fatalf("file bytes len=%d want=%d", len(body), len(want))
	}
}
