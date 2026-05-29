package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/baixuejie/image-2/internal/secret"
	"github.com/baixuejie/image-2/internal/task"
)

var ErrTaskNotFound = fmt.Errorf("mysql: %w", task.ErrNotFound)

// TaskRepo persists image_tasks rows. callback_secret is the only column
// where plaintext leaks into a backup or replica would matter, so a Sealer
// is plumbed through Insert/GetByID. nil sealer means store/read verbatim
// (dev/test fallback) — production wiring must inject a real Sealer.
type TaskRepo struct {
	db     *sql.DB
	sealer secret.Sealer
}

func NewTaskRepo(db *sql.DB) *TaskRepo {
	return &TaskRepo{db: db, sealer: secret.NoopSealer{}}
}

// WithSealer returns a copy of r that uses sealer to encrypt/decrypt
// callback_secret. The returned repo shares the same *sql.DB.
func (r *TaskRepo) WithSealer(sealer secret.Sealer) *TaskRepo {
	if sealer == nil {
		sealer = secret.NoopSealer{}
	}
	return &TaskRepo{db: r.db, sealer: sealer}
}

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
		sealed, err := r.sealer.Seal([]byte(t.CallbackSecret))
		if err != nil {
			return fmt.Errorf("seal callback secret: %w", err)
		}
		cs = sql.NullString{String: sealed, Valid: true}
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
		callbackSecret         string
	)
	err := r.db.QueryRowContext(ctx, selectTaskSQL, string(id)).Scan(
		&idStr, &t.APIKeyID, &status, &typeStr, &t.RequestPayload,
		&t.CallbackURL, &callbackSecret, &result, &errPayload,
		&t.CreatedAt, &startedAt, &finishedAt, &t.RetryCount,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	if callbackSecret != "" {
		plaintext, err := r.sealer.Open(callbackSecret)
		if err != nil {
			return nil, fmt.Errorf("open callback secret: %w", err)
		}
		t.CallbackSecret = string(plaintext)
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
	incrementRetrySQL   = `UPDATE image_tasks SET retry_count = retry_count + 1 WHERE task_id = ?`
	selectRetrySQL      = `SELECT retry_count FROM image_tasks WHERE task_id = ?`
	listPendingSinceSQL = `SELECT task_id FROM image_tasks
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
