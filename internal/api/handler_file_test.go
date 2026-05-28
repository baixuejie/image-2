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

func TestFileHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()
	path := filepath.Join(dir, "img.png")
	if err := os.WriteFile(path, []byte("PNGDATA"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}

	repo := &fileRepoStub{out: &mysqlrepo.File{
		FileID: "img_x", LocalPath: path, MimeType: "image/png", SizeBytes: 7, CreatedAt: time.Now(),
	}}
	store := &storeStub{open: func(p string) (io.ReadCloser, error) {
		if p != path {
			t.Errorf("path = %q want %q", p, path)
		}
		return os.Open(p)
	}}
	r := gin.New()
	r.GET("/v1/files/:file_id", FileHandler(repo, store))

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
	store := &storeStub{open: func(string) (io.ReadCloser, error) { return nil, errors.New("unused") }}
	r := gin.New()
	r.GET("/v1/files/:file_id", FileHandler(repo, store))

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/files/img_missing", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d", w.Code)
	}
}
