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
		f                   File
		fileID, taskID      string
		indexInTask         int
		localPath, mimeType string
		sizeBytes           int64
		createdAt           time.Time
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
