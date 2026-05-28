package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type fakeTaskRepo struct {
	get      *task.Task
	getErr   error
	running  task.TaskID
	success  task.TaskID
	failed   task.TaskID
	resultJS []byte
	errorJS  []byte
}

func (f *fakeTaskRepo) GetByID(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return f.get, f.getErr
}
func (f *fakeTaskRepo) UpdateRunning(_ context.Context, id task.TaskID, _ time.Time) error {
	f.running = id
	return nil
}
func (f *fakeTaskRepo) UpdateSuccess(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.success = id
	f.resultJS = body
	return nil
}
func (f *fakeTaskRepo) UpdateFailed(_ context.Context, id task.TaskID, body []byte, _ time.Time) error {
	f.failed = id
	f.errorJS = body
	return nil
}

type fakeFileRepo struct {
	inserted []*mysqlrepo.File
}

func (f *fakeFileRepo) Insert(_ context.Context, file *mysqlrepo.File) error {
	f.inserted = append(f.inserted, file)
	return nil
}

type fakeStore struct {
	saved [][]byte
}

func (s *fakeStore) Save(_ context.Context, id task.FileID, ext string, content io.Reader) (string, int64, error) {
	body, _ := io.ReadAll(content)
	s.saved = append(s.saved, body)
	return "/data/images/2026/05/29/" + string(id) + "." + ext, int64(len(body)), nil
}

type fakeUpstream struct {
	resp     *upstream.GenerateResponse
	err      error
	errSeq   []error
	calls    int
}

func (u *fakeUpstream) Generate(_ context.Context, _ upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	u.calls++
	if len(u.errSeq) > 0 {
		e := u.errSeq[0]
		u.errSeq = u.errSeq[1:]
		if e != nil {
			return nil, e
		}
	} else if u.err != nil {
		return nil, u.err
	}
	return u.resp, nil
}

type fakeClock struct {
	now    time.Time
	slept  []time.Duration
}

func (c *fakeClock) Now() time.Time { return c.now }
func (c *fakeClock) Sleep(d time.Duration) {
	c.slept = append(c.slept, d)
	c.now = c.now.Add(d)
}

func newProcessor(t *testing.T, tr *fakeTaskRepo, fr *fakeFileRepo, st *fakeStore, up *fakeUpstream, clk *fakeClock) *Processor {
	t.Helper()
	return &Processor{
		Tasks:         tr,
		Files:         fr,
		Store:         st,
		Upstream:      up,
		Clock:         clk,
		FileURLPrefix: "https://h/v1/files",
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

func TestProcessor_Success(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 2, "size": "1024x1024"})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 42, Images: [][]byte{
		bytes.Repeat([]byte{0x01}, 8),
		bytes.Repeat([]byte{0x02}, 16),
	}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if tr.running != tk.ID || tr.success != tk.ID {
		t.Fatalf("transitions missing: running=%q success=%q", tr.running, tr.success)
	}
	if len(fr.inserted) != 2 || len(st.saved) != 2 {
		t.Fatalf("expected 2 files, got files=%d saves=%d", len(fr.inserted), len(st.saved))
	}
	if !strings.Contains(string(tr.resultJS), `"created":42`) ||
		!strings.Contains(string(tr.resultJS), `"https://h/v1/files/`) {
		t.Fatalf("result payload missing fields: %s", tr.resultJS)
	}
}

func TestProcessor_4xxNoRetry(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{err: wrap4xx()}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process should swallow 4xx: %v", err)
	}
	if up.calls != 1 {
		t.Errorf("must not retry 4xx, calls=%d", up.calls)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed, got %+v", tr)
	}
	if !strings.Contains(string(tr.errorJS), `"upstream_error"`) {
		t.Fatalf("error payload: %s", tr.errorJS)
	}
}

func TestProcessor_5xxRetriesThenFails(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1})
	tk := &task.Task{ID: "img_t", Type: task.TypeGeneration, RequestPayload: body}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{errSeq: []error{wrap5xx(), wrap5xx(), wrap5xx()}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if up.calls != 3 {
		t.Errorf("expected 1 attempt + 2 retries, got %d", up.calls)
	}
	if len(clk.slept) != 2 || clk.slept[0] != 5*time.Second || clk.slept[1] != 30*time.Second {
		t.Errorf("backoff sequence: %v", clk.slept)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed")
	}
}

func TestProcessor_GetByIDError(t *testing.T) {
	tr := &fakeTaskRepo{getErr: errors.New("db down")}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, &fakeUpstream{}, clk)
	if err := p.Process(context.Background(), "img_x"); err == nil {
		t.Fatal("expected error from GetByID")
	}
}

func wrap4xx() error {
	return &upstream.HTTPError{StatusCode: 400, Body: []byte("bad"), Wrapped: upstream.Err4xx}
}

func wrap5xx() error {
	return &upstream.HTTPError{StatusCode: 502, Body: []byte("oops"), Wrapped: upstream.Err5xx}
}
