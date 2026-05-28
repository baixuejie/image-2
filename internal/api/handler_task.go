package api

import (
	"encoding/json"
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
		if len(t.ResultPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildResultBody(t))
			return
		}
		if len(t.ErrorPayload) > 0 {
			c.Data(http.StatusOK, "application/json", buildErrorBody(t))
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
	}
}

func buildResultBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ResultPayload)
}

func buildErrorBody(t *task.Task) []byte {
	return wrapEnvelope(t, t.ErrorPayload)
}

// wrapEnvelope merges the stored OpenAI-shape payload with the async envelope
// fields (task_id, status, created). Top-level fields from the envelope take
// precedence; everything else stored by the worker (data, usage, error, ...)
// is preserved verbatim. If the payload is missing or invalid, fall back to a
// minimal envelope with an empty data array.
func wrapEnvelope(t *task.Task, payload []byte) []byte {
	merged := map[string]any{}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &merged)
	}
	merged["task_id"] = t.ID
	merged["status"] = t.Status
	merged["created"] = t.CreatedAt.Unix()
	if _, ok := merged["data"]; !ok && len(t.ErrorPayload) == 0 {
		merged["data"] = []any{}
	}
	out, err := json.Marshal(merged)
	if err != nil {
		fallback, _ := jsonMarshal(gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
		return fallback
	}
	return out
}
