package api

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type TaskService interface {
	CreateTask(ctx context.Context, req task.CreateRequest) (*task.Task, error)
	QueryTask(ctx context.Context, id task.TaskID) (*task.Task, error)
}

type generationRequest struct {
	Model          string `json:"model"`
	Prompt         string `json:"prompt"`
	N              int    `json:"n"`
	Size           string `json:"size"`
	Quality        string `json:"quality"`
	Background     string `json:"background"`
	OutputFormat   string `json:"output_format"`
	ResponseFormat string `json:"response_format"`
	Style          string `json:"style"`
	User           string `json:"user"`
}

var allowedSizes = map[string]struct{}{
	"1024x1024": {}, "1024x1536": {}, "1536x1024": {}, "auto": {},
}

func GenerationHandler(svc TaskService, guard CallbackGuard) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body generationRequest
		if err := c.ShouldBindJSON(&body); err != nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed JSON body.", ""))
			return
		}
		if len(body.Prompt) == 0 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is required.", "prompt"))
			return
		}
		if len(body.Prompt) > 4000 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is too long.", "prompt"))
			return
		}
		if body.N == 0 {
			body.N = 1
		}
		if body.N < 1 || body.N > 10 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_n", "n must be in [1,10].", "n"))
			return
		}
		if body.Size == "" {
			body.Size = "1024x1024"
		}
		if _, ok := allowedSizes[body.Size]; !ok {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_size", "size not supported.", "size"))
			return
		}
		callbackURL := c.GetHeader("X-Callback-Url")
		if callbackURL != "" && guard != nil {
			if err := guard.Validate(callbackURL); err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_callback_url", "callback url is not allowed: "+err.Error(), "X-Callback-Url"))
				return
			}
		}
		k, _ := APIKeyFromContext(c)
		raw, _ := json.Marshal(body)

		t, err := svc.CreateTask(c.Request.Context(), task.CreateRequest{
			APIKeyID:       k.ID,
			Type:           task.TypeGeneration,
			RequestPayload: raw,
			CallbackURL:    callbackURL,
			CallbackSecret: c.GetHeader("X-Callback-Secret"),
		})
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to create task.", ""))
			return
		}
		c.JSON(http.StatusAccepted, gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
	}
}
