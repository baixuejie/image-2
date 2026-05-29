package worker

import (
	"bytes"
	"context"
	"encoding/base64"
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
	resp      *upstream.GenerateResponse
	err       error
	errSeq    []error
	calls     int
	editResp  *upstream.GenerateResponse
	editErr   error
	editSeq   []error
	editCalls int
	editReq   upstream.EditRequest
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

func (u *fakeUpstream) Edit(_ context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error) {
	u.editCalls++
	u.editReq = req
	if len(u.editSeq) > 0 {
		e := u.editSeq[0]
		u.editSeq = u.editSeq[1:]
		if e != nil {
			return nil, e
		}
	} else if u.editErr != nil {
		return nil, u.editErr
	}
	return u.editResp, nil
}

type fakeClock struct {
	now   time.Time
	slept []time.Duration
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

func TestProcessor_PropagatesUsage(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1, "size": "1024x1024"})
	tk := &task.Task{ID: "img_u", Type: task.TypeGeneration, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	usageJSON := json.RawMessage(`{"total_tokens":4096,"input_tokens":256,"output_tokens":3840,"input_tokens_details":{"text_tokens":256,"image_tokens":0}}`)
	up := &fakeUpstream{resp: &upstream.GenerateResponse{
		Created: 1, Images: [][]byte{{0x01}}, Usage: usageJSON,
	}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(tr.resultJS, &got); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	usage, ok := got["usage"].(map[string]any)
	if !ok {
		t.Fatalf("result_payload missing usage object: %s", tr.resultJS)
	}
	if int(usage["total_tokens"].(float64)) != 4096 {
		t.Errorf("total_tokens lost: %+v", usage)
	}
}

func TestProcessor_OmitsUsageWhenAbsent(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1, "size": "1024x1024"})
	tk := &task.Task{ID: "img_n", Type: task.TypeGeneration, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{{0x01}}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(tr.resultJS, &got); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if _, present := got["usage"]; present {
		t.Errorf("usage should be omitted when upstream sends none, got: %s", tr.resultJS)
	}
}

func TestProcessor_GenerationB64JSON(t *testing.T) {
	body, _ := json.Marshal(map[string]any{
		"prompt": "hi", "n": 1, "size": "1024x1024", "response_format": "b64_json",
	})
	tk := &task.Task{ID: "img_b64", Type: task.TypeGeneration, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	imgBytes := []byte("\x89PNGRAW\xFF")
	up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 7, Images: [][]byte{imgBytes}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(fr.inserted) != 0 || len(st.saved) != 0 {
		t.Fatalf("b64_json must skip file persistence: files=%d saves=%d", len(fr.inserted), len(st.saved))
	}
	var got map[string]any
	if err := json.Unmarshal(tr.resultJS, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	data := got["data"].([]any)
	if len(data) != 1 {
		t.Fatalf("data len: %d", len(data))
	}
	first := data[0].(map[string]any)
	if _, ok := first["url"]; ok {
		t.Errorf("b64_json mode must not emit url field: %v", first)
	}
	want := base64.StdEncoding.EncodeToString(imgBytes)
	if first["b64_json"] != want {
		t.Errorf("b64 mismatch: got %q want %q", first["b64_json"], want)
	}
}

func TestProcessor_EditB64JSON(t *testing.T) {
	imgBytes := []byte("RAWIMGDATA")
	imgB64 := base64.StdEncoding.EncodeToString(imgBytes)
	body, _ := json.Marshal(map[string]any{
		"prompt":          "edit me",
		"n":               1,
		"size":            "1024x1024",
		"response_format": "b64_json",
		"images":          []string{imgB64},
		"image_mimes":     []string{"image/png"},
	})
	tk := &task.Task{ID: "img_eb", Type: task.TypeEdit, RequestPayload: body, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	out := []byte("\x89PNGOUT")
	up := &fakeUpstream{editResp: &upstream.GenerateResponse{Created: 9, Images: [][]byte{out}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(fr.inserted) != 0 || len(st.saved) != 0 {
		t.Fatalf("b64_json must skip file persistence on edit: files=%d saves=%d", len(fr.inserted), len(st.saved))
	}
	var got map[string]any
	if err := json.Unmarshal(tr.resultJS, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	first := got["data"].([]any)[0].(map[string]any)
	want := base64.StdEncoding.EncodeToString(out)
	if first["b64_json"] != want {
		t.Errorf("b64 mismatch: got %q want %q", first["b64_json"], want)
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

func TestProcessor_Edit_Success(t *testing.T) {
	in := []byte("INPUT-1")
	mask := []byte("MASKBYTES")
	payload, _ := json.Marshal(map[string]any{
		"model":       "gpt-image-2",
		"prompt":      "edit me",
		"n":           1,
		"size":        "1024x1024",
		"images":      []string{base64.StdEncoding.EncodeToString(in)},
		"image_mimes": []string{"image/png"},
		"mask":        base64.StdEncoding.EncodeToString(mask),
		"mask_mime":   "image/png",
	})
	tk := &task.Task{ID: "img_e", Type: task.TypeEdit, RequestPayload: payload, Status: task.StatusPending}
	tr := &fakeTaskRepo{get: tk}
	fr := &fakeFileRepo{}
	st := &fakeStore{}
	up := &fakeUpstream{editResp: &upstream.GenerateResponse{Created: 99, Images: [][]byte{[]byte("OUT-1")}}}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, fr, st, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process: %v", err)
	}
	if up.editCalls != 1 || up.calls != 0 {
		t.Errorf("expected edit only, generate=%d edit=%d", up.calls, up.editCalls)
	}
	if tr.running != tk.ID || tr.success != tk.ID {
		t.Fatalf("transitions missing: running=%q success=%q", tr.running, tr.success)
	}
	if len(fr.inserted) != 1 || len(st.saved) != 1 || string(st.saved[0]) != "OUT-1" {
		t.Errorf("file persistence failed: files=%d saves=%v", len(fr.inserted), st.saved)
	}
	if len(up.editReq.Images) != 1 || string(up.editReq.Images[0]) != string(in) {
		t.Errorf("decoded images mismatch: %v", up.editReq.Images)
	}
	if string(up.editReq.Mask) != string(mask) {
		t.Errorf("decoded mask mismatch: %q", up.editReq.Mask)
	}
	if !strings.Contains(string(tr.resultJS), `"created":99`) {
		t.Errorf("result payload: %s", tr.resultJS)
	}
}

func TestProcessor_Edit_4xxNoRetry(t *testing.T) {
	payload, _ := json.Marshal(map[string]any{
		"model":       "gpt-image-2",
		"prompt":      "edit me",
		"n":           1,
		"size":        "1024x1024",
		"images":      []string{base64.StdEncoding.EncodeToString([]byte("IN"))},
		"image_mimes": []string{"image/png"},
	})
	tk := &task.Task{ID: "img_e", Type: task.TypeEdit, RequestPayload: payload}
	tr := &fakeTaskRepo{get: tk}
	up := &fakeUpstream{editErr: wrap4xx()}
	clk := &fakeClock{now: time.Unix(1748428800, 0)}
	p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)

	if err := p.Process(context.Background(), tk.ID); err != nil {
		t.Fatalf("process should swallow 4xx: %v", err)
	}
	if up.editCalls != 1 {
		t.Errorf("must not retry 4xx, edit calls=%d", up.editCalls)
	}
	if tr.failed != tk.ID {
		t.Fatalf("expected UpdateFailed")
	}
}

func wrap4xx() error {
	return &upstream.HTTPError{StatusCode: 400, Body: []byte("bad"), Wrapped: upstream.Err4xx}
}

func wrap5xx() error {
	return &upstream.HTTPError{StatusCode: 502, Body: []byte("oops"), Wrapped: upstream.Err5xx}
}

type fakeCallbackEnq struct {
	calls []string
	err   error
}

func (f *fakeCallbackEnq) Publish(_ context.Context, taskID string) (string, error) {
	f.calls = append(f.calls, taskID)
	return "1-0", f.err
}

func TestProcessor_EnqueuesCallback(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"prompt": "hi", "n": 1, "size": "1024x1024"})

	t.Run("success path enqueues", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_ok", Type: task.TypeGeneration, RequestPayload: body, CallbackURL: "https://hook.example.com/cb"}
		tr := &fakeTaskRepo{get: tk}
		fr := &fakeFileRepo{}
		st := &fakeStore{}
		up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{[]byte("X")}}}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{}
		p := newProcessor(t, tr, fr, st, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("process: %v", err)
		}
		if len(enq.calls) != 1 || enq.calls[0] != string(tk.ID) {
			t.Fatalf("expected 1 enqueue with %s, got %v", tk.ID, enq.calls)
		}
	})

	t.Run("failure path also enqueues", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_fail", Type: task.TypeGeneration, RequestPayload: body, CallbackURL: "https://hook.example.com/cb"}
		tr := &fakeTaskRepo{get: tk}
		up := &fakeUpstream{err: wrap4xx()}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{}
		p := newProcessor(t, tr, &fakeFileRepo{}, &fakeStore{}, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("process: %v", err)
		}
		if len(enq.calls) != 1 || enq.calls[0] != string(tk.ID) {
			t.Fatalf("expected 1 enqueue on failure, got %v", enq.calls)
		}
	})

	t.Run("no callback url means no enqueue", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_none", Type: task.TypeGeneration, RequestPayload: body}
		tr := &fakeTaskRepo{get: tk}
		fr := &fakeFileRepo{}
		st := &fakeStore{}
		up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{[]byte("X")}}}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{}
		p := newProcessor(t, tr, fr, st, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("process: %v", err)
		}
		if len(enq.calls) != 0 {
			t.Fatalf("expected no enqueue, got %v", enq.calls)
		}
	})

	t.Run("publish error is swallowed", func(t *testing.T) {
		tk := &task.Task{ID: "img_cb_pub_err", Type: task.TypeGeneration, RequestPayload: body, CallbackURL: "https://hook.example.com/cb"}
		tr := &fakeTaskRepo{get: tk}
		fr := &fakeFileRepo{}
		st := &fakeStore{}
		up := &fakeUpstream{resp: &upstream.GenerateResponse{Created: 1, Images: [][]byte{[]byte("X")}}}
		clk := &fakeClock{now: time.Unix(1748428800, 0)}
		enq := &fakeCallbackEnq{err: errors.New("redis down")}
		p := newProcessor(t, tr, fr, st, up, clk)
		p.CallbackEnq = enq

		if err := p.Process(context.Background(), tk.ID); err != nil {
			t.Fatalf("publish error must be swallowed, got %v", err)
		}
		if len(enq.calls) != 1 {
			t.Fatalf("expected 1 enqueue attempt, got %v", enq.calls)
		}
	})
}
