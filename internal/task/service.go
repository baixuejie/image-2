package task

import (
	"context"
	"time"
)

type Repo interface {
	Insert(ctx context.Context, t *Task) error
	GetByID(ctx context.Context, id TaskID) (*Task, error)
}

type UpstreamKeySelector interface {
	FirstEnabled(ctx context.Context) (UpstreamKey, error)
}

type UpstreamKey struct {
	ID  int64
	Key string
}

type Producer interface {
	Publish(ctx context.Context, taskID string) (string, error)
}

type CreateRequest struct {
	APIKeyID       int64
	Type           TaskType
	RequestPayload []byte
	CallbackURL    string
	CallbackSecret string
}

type Service struct {
	repo     Repo
	prod     Producer
	keyStore UpstreamKeySelector
	now      func() time.Time
	idFn     func() TaskID
}

func NewService(repo Repo, prod Producer) *Service {
	return &Service{repo: repo, prod: prod, now: time.Now, idFn: NewTaskID}
}

func (s *Service) WithUpstreamKeys(keys UpstreamKeySelector) *Service {
	s.keyStore = keys
	return s
}

func (s *Service) CreateTask(ctx context.Context, req CreateRequest) (*Task, error) {
	apiKeyID := req.APIKeyID
	if apiKeyID == 0 && s.keyStore != nil {
		key, err := s.keyStore.FirstEnabled(ctx)
		if err != nil {
			return nil, err
		}
		apiKeyID = key.ID
	}
	t := &Task{
		ID:             s.idFn(),
		APIKeyID:       apiKeyID,
		Status:         StatusPending,
		Type:           req.Type,
		RequestPayload: req.RequestPayload,
		CallbackURL:    req.CallbackURL,
		CallbackSecret: req.CallbackSecret,
		CreatedAt:      s.now(),
	}
	if err := s.repo.Insert(ctx, t); err != nil {
		return nil, err
	}
	if _, err := s.prod.Publish(ctx, string(t.ID)); err != nil {
		// Insert succeeded; Phase 4 reaper will republish from MySQL. Don't surface
		// the publish error so the caller can still return 202 — task is durable.
		return t, nil
	}
	return t, nil
}

func (s *Service) QueryTask(ctx context.Context, id TaskID) (*Task, error) {
	return s.repo.GetByID(ctx, id)
}
