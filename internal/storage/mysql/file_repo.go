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

func (r *FileRepo) ListCreatedBefore(ctx context.Context, cutoff time.Time, limit int) ([]File, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := r.db.QueryContext(ctx, `
SELECT file_id, task_id, index_in_task, local_path, mime_type, size_bytes, created_at
FROM image_files
WHERE created_at < ?
ORDER BY created_at ASC
LIMIT ?`, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	files := make([]File, 0)
	for rows.Next() {
		var (
			f                   File
			fileID, taskID      string
			localPath, mimeType string
		)
		if err := rows.Scan(&fileID, &taskID, &f.IndexInTask, &localPath, &mimeType, &f.SizeBytes, &f.CreatedAt); err != nil {
			return nil, err
		}
		f.FileID = task.FileID(fileID)
		f.TaskID = task.TaskID(taskID)
		f.LocalPath = localPath
		f.MimeType = mimeType
		files = append(files, f)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return files, nil
}

func (r *FileRepo) DeleteByID(ctx context.Context, id task.FileID) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM image_files WHERE file_id = ?`, string(id))
	return err
}
