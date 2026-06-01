package task

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type fakeTaskRepo struct {
	stored map[TaskID]*Task
	failOn TaskID
}

func (f *fakeTaskRepo) Insert(_ context.Context, t *Task) error {
	if t.ID == f.failOn {
		return errors.New("boom")
	}
	if f.stored == nil {
		f.stored = map[TaskID]*Task{}
	}
	cp := *t
	f.stored[t.ID] = &cp
	return nil
}

func (f *fakeTaskRepo) GetByID(_ context.Context, id TaskID) (*Task, error) {
	t, ok := f.stored[id]
	if !ok {
		return nil, ErrNotFound
	}
	return t, nil
}

type fakeProducer struct {
	published []string
	failNext  bool
}

func (f *fakeProducer) Publish(_ context.Context, id string) (string, error) {
	if f.failNext {
		return "", errors.New("xadd failed")
	}
	f.published = append(f.published, id)
	return "1-0", nil
}

type fakeUpstreamKeySelector struct {
	key UpstreamKey
	err error
}

func (f fakeUpstreamKeySelector) FirstEnabled(context.Context) (UpstreamKey, error) {
	if f.err != nil {
		return UpstreamKey{}, f.err
	}
	return f.key, nil
}

func TestService_CreateTask(t *testing.T) {
	repo := &fakeTaskRepo{}
	prod := &fakeProducer{}
	svc := NewService(repo, prod)

	body, err := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	if err != nil {
		t.Fatal(err)
	}
	req := CreateRequest{
		APIKeyID:       42,
		Type:           TypeGeneration,
		RequestPayload: body,
		CallbackURL:    "https://example.com/cb",
		CallbackSecret: "s3cret",
	}
	got, err := svc.CreateTask(context.Background(), req)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if got.Status != StatusPending || got.APIKeyID != 42 || got.CallbackURL != "https://example.com/cb" {
		t.Errorf("unexpected: %+v", got)
	}
	if len(prod.published) != 1 || prod.published[0] != string(got.ID) {
		t.Errorf("publish mismatch: %v", prod.published)
	}
	if got.CreatedAt.IsZero() {
		t.Error("created_at zero")
	}
}

func TestService_CreateTask_UsesFirstEnabledUpstreamKeyWhenRequestHasNoKeyID(t *testing.T) {
	repo := &fakeTaskRepo{}
	prod := &fakeProducer{}
	svc := NewService(repo, prod).WithUpstreamKeys(fakeUpstreamKeySelector{key: UpstreamKey{ID: 7, Key: "sk-upstream"}})

	got, err := svc.CreateTask(context.Background(), CreateRequest{Type: TypeGeneration, RequestPayload: []byte("{}")})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if got.APIKeyID != 7 {
		t.Fatalf("APIKeyID = %d, want selected upstream key id 7", got.APIKeyID)
	}
}

func TestService_CreateTask_ReturnsErrorWhenNoUpstreamKeyAvailable(t *testing.T) {
	repo := &fakeTaskRepo{}
	prod := &fakeProducer{}
	svc := NewService(repo, prod).WithUpstreamKeys(fakeUpstreamKeySelector{err: errors.New("no upstream key")})

	_, err := svc.CreateTask(context.Background(), CreateRequest{Type: TypeGeneration, RequestPayload: []byte("{}")})
	if err == nil {
		t.Fatal("expected upstream key selection error")
	}
	if len(repo.stored) != 0 {
		t.Fatalf("task should not be stored without upstream key: %+v", repo.stored)
	}
	if len(prod.published) != 0 {
		t.Fatalf("task should not be published without upstream key: %+v", prod.published)
	}
}

func TestService_CreateTask_RepoFailsBeforePublish(t *testing.T) {
	repo := &fakeTaskRepo{failOn: "fail"}
	prod := &fakeProducer{}
	svc := NewService(repo, prod)
	svc.idFn = func() TaskID { return "fail" }

	_, err := svc.CreateTask(context.Background(), CreateRequest{Type: TypeGeneration, RequestPayload: []byte("{}")})
	if err == nil {
		t.Fatal("expected error")
	}
	if len(prod.published) != 0 {
		t.Error("must not publish if insert failed")
	}
}

func TestService_CreateTask_PublishFailsStillReturnsTask(t *testing.T) {
	repo := &fakeTaskRepo{}
	prod := &fakeProducer{failNext: true}
	svc := NewService(repo, prod)

	got, err := svc.CreateTask(context.Background(), CreateRequest{Type: TypeGeneration, RequestPayload: []byte("{}")})
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if got == nil || got.Status != StatusPending {
		t.Fatalf("expected pending task, got %+v", got)
	}
	if _, ok := repo.stored[got.ID]; !ok {
		t.Error("task should remain in repo")
	}
}

func TestService_QueryTask(t *testing.T) {
	repo := &fakeTaskRepo{}
	repo.stored = map[TaskID]*Task{"img_1": {ID: "img_1", Status: StatusRunning}}
	svc := NewService(repo, &fakeProducer{})
	got, err := svc.QueryTask(context.Background(), "img_1")
	if err != nil || got.Status != StatusRunning {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	if _, err := svc.QueryTask(context.Background(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("err=%v", err)
	}
}
