package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type stubService struct {
	gotReq task.CreateRequest
	out    *task.Task
	err    error
}

func (s *stubService) CreateTask(_ context.Context, r task.CreateRequest) (*task.Task, error) {
	s.gotReq = r
	return s.out, s.err
}

func (s *stubService) QueryTask(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return nil, nil
}

type stubGuard struct {
	err error
	got string
}

func (g *stubGuard) Validate(rawURL string) error {
	g.got = rawURL
	return g.err
}

func TestGenerationHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_x", Status: task.StatusPending}}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc, guard))

	body, _ := json.Marshal(map[string]any{
		"model": "gpt-image-2", "prompt": "hi", "n": 1, "size": "1024x1024",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Callback-Url", "https://hook.example.com/cb")
	req.Header.Set("X-Callback-Secret", "shh")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 202 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"task_id":"img_x"`) ||
		!strings.Contains(w.Body.String(), `"status":"pending"`) {
		t.Fatalf("body=%s", w.Body.String())
	}
	if svc.gotReq.CallbackURL != "https://hook.example.com/cb" || svc.gotReq.CallbackSecret != "shh" {
		t.Errorf("callback not propagated: %+v", svc.gotReq)
	}
	if svc.gotReq.APIKeyID != 7 {
		t.Errorf("api key id not propagated: %+v", svc.gotReq)
	}
	if svc.gotReq.Type != task.TypeGeneration {
		t.Errorf("type wrong: %v", svc.gotReq.Type)
	}
	if guard.got != "https://hook.example.com/cb" {
		t.Errorf("guard not invoked: got=%q", guard.got)
	}
}

func TestGenerationHandler_ValidationErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc, guard))

	cases := map[string]map[string]any{
		"empty prompt": {"model": "gpt-image-2", "prompt": "", "n": 1, "size": "1024x1024"},
		"bad size":     {"model": "gpt-image-2", "prompt": "hi", "n": 1, "size": "9x9"},
		"big n":        {"model": "gpt-image-2", "prompt": "hi", "n": 99, "size": "1024x1024"},
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			b, _ := json.Marshal(body)
			req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != 400 {
				t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
			}
			if !strings.Contains(w.Body.String(), "invalid_request_error") {
				t.Fatalf("body=%s", w.Body.String())
			}
		})
	}
}

func TestGenerationHandler_RejectsInvalidCallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_x", Status: task.StatusPending}}
	guard := &stubGuard{err: errors.New("nope")}
	r := gin.New()
	r.Use(injectAPIKey(7))
	r.POST("/v1/images/generations", GenerationHandler(svc, guard))

	body, _ := json.Marshal(map[string]any{
		"model": "gpt-image-2", "prompt": "hi", "n": 1, "size": "1024x1024",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Callback-Url", "http://10.0.0.5/cb")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_callback_url") {
		t.Fatalf("body should mention invalid_callback_url: %s", w.Body.String())
	}
	if guard.got != "http://10.0.0.5/cb" {
		t.Fatalf("guard not invoked: %q", guard.got)
	}
}
