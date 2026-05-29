package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type fileRepoStub struct {
	out *mysqlrepo.File
	err error
}

func (f *fileRepoStub) GetByID(_ context.Context, _ task.FileID) (*mysqlrepo.File, error) {
	return f.out, f.err
}

type storeStub struct {
	open func(path string) (io.ReadCloser, error)
}

func (s *storeStub) Open(path string) (io.ReadCloser, error) { return s.open(path) }

type taskOwnerStub struct {
	out *task.Task
	err error
}

func (s *taskOwnerStub) GetByID(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return s.out, s.err
}

// withAPIKey injects an APIKey into the gin context so the handler under test
// can read it the same way the real auth middleware would.
func withAPIKey(h gin.HandlerFunc, id int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(apiKeyContextKey, mysqlrepo.APIKey{ID: id, Enabled: true})
		h(c)
	}
}

func TestFileHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()
	path := filepath.Join(dir, "img.png")
	if err := os.WriteFile(path, []byte("PNGDATA"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}

	repo := &fileRepoStub{out: &mysqlrepo.File{
		FileID: "img_x", TaskID: "tsk_a", LocalPath: path, MimeType: "image/png", SizeBytes: 7, CreatedAt: time.Now(),
	}}
	owner := &taskOwnerStub{out: &task.Task{ID: "tsk_a", APIKeyID: 42}}
	store := &storeStub{open: func(p string) (io.ReadCloser, error) {
		if p != path {
			t.Errorf("path = %q want %q", p, path)
		}
		return os.Open(p)
	}}
	r := gin.New()
	r.GET("/v1/files/:file_id", withAPIKey(FileHandler(repo, owner, store), 42))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_x", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if w.Body.String() != "PNGDATA" {
		t.Fatalf("body=%q", w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "image/png" {
		t.Errorf("ct=%q", ct)
	}
}

func TestFileHandler_NotFound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &fileRepoStub{err: mysqlrepo.ErrFileNotFound}
	owner := &taskOwnerStub{}
	store := &storeStub{open: func(string) (io.ReadCloser, error) { return nil, errors.New("unused") }}
	r := gin.New()
	r.GET("/v1/files/:file_id", withAPIKey(FileHandler(repo, owner, store), 42))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_missing", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d", w.Code)
	}
}

// Foreign API key requesting another tenant's file must see 404 — never 403,
// because that would leak existence of someone else's file_id.
func TestFileHandler_ForeignAPIKey_Returns404(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()
	path := filepath.Join(dir, "img.png")
	if err := os.WriteFile(path, []byte("PNGDATA"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	repo := &fileRepoStub{out: &mysqlrepo.File{
		FileID: "img_x", TaskID: "tsk_a", LocalPath: path, MimeType: "image/png", SizeBytes: 7, CreatedAt: time.Now(),
	}}
	owner := &taskOwnerStub{out: &task.Task{ID: "tsk_a", APIKeyID: 99}}
	openCalls := 0
	store := &storeStub{open: func(string) (io.ReadCloser, error) {
		openCalls++
		return os.Open(path)
	}}
	r := gin.New()
	r.GET("/v1/files/:file_id", withAPIKey(FileHandler(repo, owner, store), 42))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_x", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if openCalls != 0 {
		t.Errorf("file must not be opened on ownership mismatch (got %d opens)", openCalls)
	}
}

// If the task row is gone (cleanup edge case) we also return 404 — we cannot
// authorize a file whose owning task no longer exists.
func TestFileHandler_TaskMissing_Returns404(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &fileRepoStub{out: &mysqlrepo.File{
		FileID: "img_x", TaskID: "tsk_a", LocalPath: "/nope", MimeType: "image/png", SizeBytes: 1, CreatedAt: time.Now(),
	}}
	owner := &taskOwnerStub{err: mysqlrepo.ErrTaskNotFound}
	store := &storeStub{open: func(string) (io.ReadCloser, error) { return nil, errors.New("unused") }}
	r := gin.New()
	r.GET("/v1/files/:file_id", withAPIKey(FileHandler(repo, owner, store), 42))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_x", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
}
