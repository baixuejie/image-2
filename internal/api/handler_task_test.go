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
