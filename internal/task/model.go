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

type Type string

const (
	TypeGeneration Type = "generation"
	TypeEdit       Type = "edit"
)

type Task struct {
	ID             TaskID
	APIKeyID       int64
	Status         Status
	Type           Type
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
