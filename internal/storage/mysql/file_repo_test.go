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
