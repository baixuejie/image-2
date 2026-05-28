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
