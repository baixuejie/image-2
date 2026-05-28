package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/gin-gonic/gin"
)

type stubAPIKeyRepo struct {
	keyByHash map[string]mysqlrepo.APIKey
}

func (s *stubAPIKeyRepo) FindByHash(_ context.Context, h string) (mysqlrepo.APIKey, error) {
	if k, ok := s.keyByHash[h]; ok {
		return k, nil
	}
	return mysqlrepo.APIKey{}, mysqlrepo.ErrAPIKeyNotFound
}

func TestAuthMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	plain := "sk-good"
	sum := sha256.Sum256([]byte(plain))
	hash := hex.EncodeToString(sum[:])
	disabledHash := sha256.Sum256([]byte("sk-disabled"))
	disabledHashStr := hex.EncodeToString(disabledHash[:])

	repo := &stubAPIKeyRepo{keyByHash: map[string]mysqlrepo.APIKey{
		hash:            {ID: 7, KeyHash: hash, Name: "t", RateLimitRPM: 60, RateLimitRPS: 5, Enabled: true},
		disabledHashStr: {ID: 8, KeyHash: disabledHashStr, Name: "d", RateLimitRPM: 60, RateLimitRPS: 5, Enabled: false},
	}}

	r := gin.New()
	r.Use(AuthMiddleware(repo))
	r.GET("/x", func(c *gin.Context) {
		k, _ := APIKeyFromContext(c)
		c.JSON(200, gin.H{"id": k.ID})
	})

	tests := []struct {
		name       string
		header     string
		wantStatus int
		wantBody   string
	}{
		{"missing", "", 401, "invalid_api_key"},
		{"wrong scheme", "Token sk-good", 401, "invalid_api_key"},
		{"unknown key", "Bearer sk-bad", 401, "invalid_api_key"},
		{"disabled", "Bearer sk-disabled", 401, "invalid_api_key"},
		{"ok", "Bearer sk-good", 200, `"id":7`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/x", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != tc.wantStatus {
				t.Fatalf("status=%d want %d body=%s", w.Code, tc.wantStatus, w.Body.String())
			}
			if !strings.Contains(w.Body.String(), tc.wantBody) {
				t.Fatalf("body=%s want contain %q", w.Body.String(), tc.wantBody)
			}
		})
	}
}
