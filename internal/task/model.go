package task

import (
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

var ErrNotFound = errors.New("task not found")
var ErrFileNotFound = errors.New("file not found")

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
