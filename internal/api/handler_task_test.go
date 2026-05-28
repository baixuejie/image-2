package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type queryStub struct {
	out *task.Task
	err error
}

func (q *queryStub) CreateTask(_ context.Context, _ task.CreateRequest) (*task.Task, error) {
	return nil, nil
}
func (q *queryStub) QueryTask(_ context.Context, _ task.TaskID) (*task.Task, error) {
	return q.out, q.err
}

func TestTaskHandler_Pending(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &queryStub{out: &task.Task{
		ID: "img_abc", Status: task.StatusPending, CreatedAt: time.Unix(1748428800, 0),
	}}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_abc", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	var got map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &got)
	if got["task_id"] != "img_abc" || got["status"] != "pending" {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestTaskHandler_NotFound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &queryStub{err: mysqlrepo.ErrTaskNotFound}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_missing", nil))
	if w.Code != 404 {
		t.Fatalf("code=%d", w.Code)
	}
}

func TestTaskHandler_Success(t *testing.T) {
	gin.SetMode(gin.TestMode)
	result := []byte(`{"created":1,"data":[{"url":"https://x/v1/files/img_y"}]}`)
	svc := &queryStub{out: &task.Task{
		ID:            "img_abc",
		Status:        task.StatusSuccess,
		CreatedAt:     time.Unix(1748428800, 0),
		ResultPayload: result,
	}}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_abc", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("json: %v body=%s", err, w.Body.String())
	}
	if got["task_id"] != "img_abc" || got["status"] != "success" {
		t.Fatalf("envelope: %+v", got)
	}
	data, _ := got["data"].([]any)
	if len(data) != 1 {
		t.Fatalf("data=%+v", got["data"])
	}
	first, _ := data[0].(map[string]any)
	if first["url"] != "https://x/v1/files/img_y" {
		t.Fatalf("data[0]=%+v", first)
	}
}

func TestTaskHandler_Failed(t *testing.T) {
	gin.SetMode(gin.TestMode)
	errBody := []byte(`{"error":{"type":"server_error","code":"upstream_timeout","message":"boom"}}`)
	svc := &queryStub{out: &task.Task{
		ID:           "img_abc",
		Status:       task.StatusFailed,
		CreatedAt:    time.Unix(1748428800, 0),
		ErrorPayload: errBody,
	}}
	r := gin.New()
	r.GET("/v1/tasks/:task_id", TaskHandler(svc))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/tasks/img_abc", nil))
	if w.Code != 200 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("json: %v body=%s", err, w.Body.String())
	}
	if got["task_id"] != "img_abc" || got["status"] != "failed" {
		t.Fatalf("envelope: %+v", got)
	}
	errObj, _ := got["error"].(map[string]any)
	if errObj["code"] != "upstream_timeout" || errObj["type"] != "server_error" {
		t.Fatalf("error obj: %+v", errObj)
	}
}
