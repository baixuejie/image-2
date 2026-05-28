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
