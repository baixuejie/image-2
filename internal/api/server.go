package api

import (
	"net/http"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type Deps struct {
	Registry    *prometheus.Registry
	Metrics     *metrics.Metrics
	APIKeys     APIKeyFinder
	RateLimiter *ratelimit.Limiter
	TaskService TaskService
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
	}

	return r
}
