package api

import (
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
)

func injectAPIKey(id int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Set(apiKeyContextKey, mysqlrepo.APIKey{ID: id, RateLimitRPM: 9999, RateLimitRPS: 9999, Enabled: true})
		c.Next()
	}
}
