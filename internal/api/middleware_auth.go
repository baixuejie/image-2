package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/baixuejie/image-2/internal/apperr"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
)

type APIKeyFinder interface {
	FindByHash(ctx context.Context, hash string) (mysqlrepo.APIKey, error)
}

const apiKeyContextKey = "image2.apikey"

func AuthMiddleware(repo APIKeyFinder) gin.HandlerFunc {
	return func(c *gin.Context) {
		auth := c.GetHeader("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") {
			abortInvalidKey(c)
			return
		}
		raw := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if raw == "" {
			abortInvalidKey(c)
			return
		}
		sum := sha256.Sum256([]byte(raw))
		hash := hex.EncodeToString(sum[:])
		k, err := repo.FindByHash(c.Request.Context(), hash)
		if errors.Is(err, mysqlrepo.ErrAPIKeyNotFound) || (err == nil && !k.Enabled) {
			abortInvalidKey(c)
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "auth lookup failed", ""))
			return
		}
		c.Set(apiKeyContextKey, k)
		c.Next()
	}
}

func APIKeyFromContext(c *gin.Context) (mysqlrepo.APIKey, bool) {
	v, ok := c.Get(apiKeyContextKey)
	if !ok {
		return mysqlrepo.APIKey{}, false
	}
	k, ok := v.(mysqlrepo.APIKey)
	return k, ok
}

func abortInvalidKey(c *gin.Context) {
	renderErr(c, apperr.New(401, "authentication_error", "invalid_api_key", "Invalid or missing API key.", ""))
}
