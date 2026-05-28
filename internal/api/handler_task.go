package api

import (
	"errors"
	"net/http"

	"github.com/baixuejie/image-2/internal/apperr"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

func TaskHandler(svc TaskService) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := task.TaskID(c.Param("task_id"))
		t, err := svc.QueryTask(c.Request.Context(), id)
		if errors.Is(err, mysqlrepo.ErrTaskNotFound) {
			renderErr(c, apperr.New(404, "not_found_error", "task_not_found", "Task not found.", "task_id"))
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to load task.", ""))
			return
		}
		out := gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		}
		if len(t.ResultPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildResultBody(t))
			return
		}
		if len(t.ErrorPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildErrorBody(t))
			return
		}
		c.JSON(http.StatusOK, out)
	}
}

func buildResultBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ResultPayload, "result")
}

func buildErrorBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ErrorPayload, "error")
}

// wrapEnvelope is a Phase-2 stub. payload and kind are reserved for Phase 3
// when the worker populates ResultPayload/ErrorPayload; until then data is
// always returned as an empty array regardless of what is stored.
func wrapEnvelope(t *task.Task, _ []byte, _ string) []byte {
	out, _ := jsonMarshal(gin.H{
		"task_id": t.ID,
		"status":  t.Status,
		"created": t.CreatedAt.Unix(),
		"data":    []any{},
	})
	return out
}
