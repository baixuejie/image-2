package api

import (
	"context"
	"io"
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/ratelimit"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type FileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type LocalFiles interface {
	Open(path string) (io.ReadCloser, error)
}

// TaskOwnerFinder is the read-only task lookup the file handler uses to
// authorize a download against the requesting API key.
type TaskOwnerFinder interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
}

// CallbackGuard validates a user-supplied callback URL before we accept the
// task. Implementations must reject SSRF-prone URLs (loopback, private,
// link-local) and any non-http/https schemes.
type CallbackGuard interface {
	Validate(rawURL string) error
}

type Deps struct {
	Registry      *prometheus.Registry
	Metrics       *metrics.Metrics
	APIKeys       APIKeyFinder
	RateLimiter   *ratelimit.Limiter
	TaskService   TaskService
	TaskOwners    TaskOwnerFinder
	Files         FileFinder
	LocalFiles    LocalFiles
	CallbackGuard CallbackGuard
}

func NewServer(d Deps) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	r.GET("/metrics", gin.WrapH(metrics.Handler(d.Registry)))

	if d.APIKeys != nil && d.RateLimiter != nil && d.TaskService != nil {
		v1 := r.Group("/v1", AuthMiddleware(d.APIKeys), RateLimitMiddleware(d.RateLimiter))
		v1.POST("/images/generations", GenerationHandler(d.TaskService, d.CallbackGuard))
		v1.POST("/images/edits", EditHandler(d.TaskService, d.CallbackGuard))
		v1.GET("/tasks/:task_id", TaskHandler(d.TaskService))
		if d.Files != nil && d.LocalFiles != nil && d.TaskOwners != nil {
			v1.GET("/files/:file_id", FileHandler(d.Files, d.TaskOwners, d.LocalFiles))
		}
	}

	return r
}
