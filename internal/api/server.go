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

// FileFinder and LocalFiles are exported aliases for the route-local
// interfaces in handler_file.go so cmd/server can plug in concrete deps.
type FileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type LocalFiles interface {
	Open(path string) (io.ReadCloser, error)
}

type Deps struct {
	Registry    *prometheus.Registry
	Metrics     *metrics.Metrics
	APIKeys     APIKeyFinder
	RateLimiter *ratelimit.Limiter
	TaskService TaskService
	Files       FileFinder
	LocalFiles  LocalFiles
}

func NewServer(d Deps) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	r.GET("/metrics", gin.WrapH(metrics.Handler(d.Registry)))

	if d.APIKeys != nil && d.RateLimiter != nil && d.TaskService != nil {
		v1 := r.Group("/v1", AuthMiddleware(d.APIKeys), RateLimitMiddleware(d.RateLimiter))
		v1.POST("/images/generations", GenerationHandler(d.TaskService))
		v1.GET("/tasks/:task_id", TaskHandler(d.TaskService))
		if d.Files != nil && d.LocalFiles != nil {
			v1.GET("/files/:file_id", FileHandler(d.Files, d.LocalFiles))
		}
	}

	return r
}
