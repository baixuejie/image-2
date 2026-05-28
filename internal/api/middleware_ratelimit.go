package api

import (
	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/gin-gonic/gin"
)

func RateLimitMiddleware(l *ratelimit.Limiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		k, ok := APIKeyFromContext(c)
		if !ok {
			c.Next()
			return
		}
		allowed, dim, err := l.Allow(c.Request.Context(), k.ID, k.RateLimitRPM, k.RateLimitRPS)
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "rate limit check failed", ""))
			return
		}
		if !allowed {
			c.Header("X-RateLimit-Dim", dim)
			renderErr(c, apperr.New(429, "rate_limit_error", "rate_limit_exceeded", "Rate limit exceeded ("+dim+").", ""))
			return
		}
		c.Next()
	}
}
