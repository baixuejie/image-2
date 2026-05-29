package mysql

import (
	"context"
	"database/sql"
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

	// Seed an api key row to satisfy the logical relation.
	if _, err := db.Exec(
		`INSERT INTO api_keys (key_hash, name, rate_limit_rpm, rate_limit_rps, enabled, created_at)
		 VALUES ('h-task-test','t',60,5,1,NOW()) ON DUPLICATE KEY UPDATE name=VALUES(name)`,
	); err != nil {
		t.Fatalf("seed key: %v", err)
	}
	var apiKeyID int64
	if err := db.QueryRow(`SELECT id FROM api_keys WHERE key_hash='h-task-test'`).Scan(&apiKeyID); err != nil {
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

	got, err := repo.GetByID(context.Background(), id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.ID != id || got.Status != task.StatusPending || string(got.RequestPayload) != string(body) {
		t.Errorf("mismatch: %+v", got)
	}
	if got.Type != task.TypeGeneration {
		t.Errorf("type mismatch: %v", got.Type)
	}

	if _, err := repo.GetByID(context.Background(), task.TaskID("img_missing")); !errors.Is(err, ErrTaskNotFound) {
		t.Errorf("err = %v want ErrTaskNotFound", err)
	}
}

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
