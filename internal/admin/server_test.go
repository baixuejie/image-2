package admin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
)

func TestGuideIsPublic(t *testing.T) {
	srv := newTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/guide", nil)
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	var got struct {
		Title  string `json:"title"`
		Docs   []any  `json:"docs"`
		Errors []struct {
			HTTP        int    `json:"http_status"`
			Code        string `json:"code"`
			Description string `json:"description"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode guide: %v", err)
	}
	if got.Title != "Images API 集成指导" {
		t.Fatalf("title = %q", got.Title)
	}
	if len(got.Docs) == 0 {
		t.Fatalf("guide docs missing: %s", w.Body.String())
	}
	body := w.Body.String()
	for _, forbidden := range []string{"Authorization: Bearer", "invalid_api_key", "rate_limit_exceeded"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("guide must not mention service API key auth or per-key rate limits, found %q in %s", forbidden, body)
		}
	}
	for _, required := range []string{"上游 API Key", "用户维护", "业务接口不需要"} {
		if !strings.Contains(body, required) {
			t.Fatalf("guide missing %q: %s", required, body)
		}
	}
	wantCodes := map[string]bool{
		"invalid_prompt":       false,
		"invalid_image_type":   false,
		"invalid_callback_url": false,
		"file_not_found":       false,
		"internal_error":       false,
	}
	for _, item := range got.Errors {
		if _, ok := wantCodes[item.Code]; ok {
			wantCodes[item.Code] = item.Description != "" && item.HTTP > 0
		}
	}
	for code, ok := range wantCodes {
		if !ok {
			t.Fatalf("guide error table missing %s: %+v", code, got.Errors)
		}
	}
}

func TestUsersRequireLogin(t *testing.T) {
	srv := newTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/users", nil)
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestLoginAndSession(t *testing.T) {
	srv := newTestServer(t)
	bad := httptest.NewRequest(http.MethodPost, "/admin/api/login", strings.NewReader(`{"username":"admin","password":"bad"}`))
	bad.Header.Set("Content-Type", "application/json")
	badW := httptest.NewRecorder()
	srv.ServeHTTP(badW, bad)
	if badW.Code != http.StatusUnauthorized {
		t.Fatalf("bad login status = %d, want 401", badW.Code)
	}

	good := httptest.NewRequest(http.MethodPost, "/admin/api/login", strings.NewReader(`{"username":"admin","password":"secret"}`))
	good.Header.Set("Content-Type", "application/json")
	goodW := httptest.NewRecorder()
	srv.ServeHTTP(goodW, good)
	if goodW.Code != http.StatusOK {
		t.Fatalf("good login status = %d, want 200 body=%s", goodW.Code, goodW.Body.String())
	}
	if len(goodW.Result().Cookies()) == 0 {
		t.Fatal("login did not set a cookie")
	}

	session := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
	session.AddCookie(goodW.Result().Cookies()[0])
	sessionW := httptest.NewRecorder()
	srv.ServeHTTP(sessionW, session)
	if sessionW.Code != http.StatusOK {
		t.Fatalf("session status = %d, want 200", sessionW.Code)
	}
	if !strings.Contains(sessionW.Body.String(), `"authenticated":true`) {
		t.Fatalf("session body = %s", sessionW.Body.String())
	}
}

func TestCreateUserStoresHashNotPlaintext(t *testing.T) {
	store := &fakeUserStore{}
	srv := newTestServerWithStore(t, store, nil)
	cookie := loginCookie(t, srv)
	req := httptest.NewRequest(http.MethodPost, "/admin/api/users", strings.NewReader(`{
		"name":"dev",
		"username":"alice",
		"email":"alice@example.com",
		"display_name":"Alice Chen",
		"organization":"Example Inc",
		"phone":"+86-13800000000",
		"remark":"production image workload",
		"api_key":"plain-key",
		"rate_limit_rpm":600,
		"rate_limit_rps":5
	}`))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 body=%s", w.Code, w.Body.String())
	}
	sum := sha256.Sum256([]byte("plain-key"))
	wantHash := hex.EncodeToString(sum[:])
	if store.created.KeyHash != wantHash {
		t.Fatalf("stored hash = %q, want %q", store.created.KeyHash, wantHash)
	}
	if store.created.KeyHash == "plain-key" {
		t.Fatal("stored plaintext api key")
	}
	if store.created.UpstreamKey != "plain-key" {
		t.Fatalf("stored upstream key = %q, want plaintext upstream key for worker", store.created.UpstreamKey)
	}
	if store.created.Username != "alice" || store.created.Email != "alice@example.com" || store.created.DisplayName != "Alice Chen" ||
		store.created.Organization != "Example Inc" || store.created.Phone != "+86-13800000000" || store.created.Remark != "production image workload" {
		t.Fatalf("created profile fields not stored: %+v", store.created)
	}
}

func TestUpdateUserStoresProfileFields(t *testing.T) {
	store := &fakeUserStore{}
	srv := newTestServerWithStore(t, store, nil)
	cookie := loginCookie(t, srv)
	req := httptest.NewRequest(http.MethodPatch, "/admin/api/users/12", strings.NewReader(`{
		"name":"display",
		"username":"bob",
		"email":"bob@example.com",
		"display_name":"Bob Li",
		"organization":"Ops",
		"phone":"010-12345678",
		"remark":"backup upstream key",
		"rate_limit_rpm":1200,
		"rate_limit_rps":10
	}`))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 body=%s", w.Code, w.Body.String())
	}
	if store.updated.Username != "bob" || store.updated.Email != "bob@example.com" || store.updated.DisplayName != "Bob Li" ||
		store.updated.Organization != "Ops" || store.updated.Phone != "010-12345678" || store.updated.Remark != "backup upstream key" {
		t.Fatalf("updated profile fields not stored: %+v", store.updated)
	}
	if store.updated.RateLimitRPM != 1200 || store.updated.RateLimitRPS != 10 {
		t.Fatalf("updated limits not stored: %+v", store.updated)
	}
}

func TestCreateUserRejectsInvalidEmail(t *testing.T) {
	srv := newTestServerWithStore(t, &fakeUserStore{}, nil)
	cookie := loginCookie(t, srv)
	req := httptest.NewRequest(http.MethodPost, "/admin/api/users", strings.NewReader(`{
		"name":"dev",
		"username":"alice",
		"email":"not-an-email",
		"api_key":"plain-key",
		"rate_limit_rpm":600,
		"rate_limit_rps":5
	}`))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 body=%s", w.Code, w.Body.String())
	}
}

func TestLogsRequireLoginAndReturnBufferedEntries(t *testing.T) {
	logs := NewLogBuffer(10)
	_, _ = logs.Write([]byte(`{"level":"info","msg":"started"}` + "\n"))
	srv := newTestServerWithStore(t, &fakeUserStore{}, logs)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/logs", nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauth logs status = %d, want 401", w.Code)
	}

	authReq := httptest.NewRequest(http.MethodGet, "/admin/api/logs?q=started", nil)
	authReq.AddCookie(loginCookie(t, srv))
	authW := httptest.NewRecorder()
	srv.ServeHTTP(authW, authReq)
	if authW.Code != http.StatusOK {
		t.Fatalf("auth logs status = %d, want 200 body=%s", authW.Code, authW.Body.String())
	}
	if !strings.Contains(authW.Body.String(), "started") {
		t.Fatalf("logs body missing entry: %s", authW.Body.String())
	}
}

func TestSettingsRequireLoginAndCanBeUpdated(t *testing.T) {
	settings := &fakeSettingsStore{
		snapshot: SettingsSnapshot{
			UpstreamBaseURL:          "https://old.example.com",
			UpstreamConcurrencyLimit: 2,
			ImageRetentionDays:       3,
		},
	}
	srv := newTestServerWithDeps(t, &fakeUserStore{}, nil, settings)

	req := httptest.NewRequest(http.MethodGet, "/admin/api/settings", nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauth settings status = %d, want 401", w.Code)
	}

	body := `{"upstream_base_url":"https://new.example.com","upstream_concurrency_limit":5,"image_retention_days":7}`
	authReq := httptest.NewRequest(http.MethodPut, "/admin/api/settings", strings.NewReader(body))
	authReq.Header.Set("Content-Type", "application/json")
	authReq.AddCookie(loginCookie(t, srv))
	authW := httptest.NewRecorder()
	srv.ServeHTTP(authW, authReq)
	if authW.Code != http.StatusOK {
		t.Fatalf("update settings status = %d, want 200 body=%s", authW.Code, authW.Body.String())
	}
	if settings.updated.UpstreamBaseURL != "https://new.example.com" || settings.updated.UpstreamConcurrencyLimit != 5 || settings.updated.ImageRetentionDays != 7 {
		t.Fatalf("updated settings = %+v", settings.updated)
	}
	if strings.Contains(authW.Body.String(), "upstream_api_key") {
		t.Fatalf("settings response must not include upstream_api_key: %s", authW.Body.String())
	}
}

func newTestServer(t *testing.T) *Server {
	t.Helper()
	return newTestServerWithStore(t, &fakeUserStore{}, nil)
}

func newTestServerWithStore(t *testing.T, store UserStore, logs *LogBuffer) *Server {
	t.Helper()
	return newTestServerWithDeps(t, store, logs, nil)
}

func newTestServerWithDeps(t *testing.T, store UserStore, logs *LogBuffer, settings SettingsStore) *Server {
	t.Helper()
	if logs == nil {
		logs = NewLogBuffer(10)
	}
	return New(Config{
		Username:      "admin",
		Password:      "secret",
		SessionSecret: "test-secret",
		StaticDir:     t.TempDir(),
	}, store, logs, settings)
}

func loginCookie(t *testing.T, srv *Server) *http.Cookie {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/admin/api/login", bytes.NewBufferString(`{"username":"admin","password":"secret"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("login status = %d body=%s", w.Code, w.Body.String())
	}
	cookies := w.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("login did not set cookie")
	}
	return cookies[0]
}

type fakeUserStore struct {
	users   []mysqlrepo.APIKey
	created mysqlrepo.CreateAPIKeyParams
	updated mysqlrepo.UpdateAPIKeyParams
	enabled bool
}

func (f *fakeUserStore) ListAPIKeys(_ context.Context) ([]mysqlrepo.APIKey, error) {
	return f.users, nil
}

func (f *fakeUserStore) CreateAPIKey(_ context.Context, p mysqlrepo.CreateAPIKeyParams) (mysqlrepo.APIKey, error) {
	f.created = p
	return mysqlrepo.APIKey{
		ID:           1,
		KeyHash:      p.KeyHash,
		Username:     p.Username,
		Email:        p.Email,
		DisplayName:  p.DisplayName,
		Organization: p.Organization,
		Phone:        p.Phone,
		Remark:       p.Remark,
		Name:         p.Name,
		RateLimitRPM: p.RateLimitRPM,
		RateLimitRPS: p.RateLimitRPS,
		Enabled:      p.Enabled,
		CreatedAt:    time.Unix(1700000000, 0).UTC(),
	}, nil
}

func (f *fakeUserStore) UpdateAPIKey(_ context.Context, id int64, p mysqlrepo.UpdateAPIKeyParams) (mysqlrepo.APIKey, error) {
	f.updated = p
	return mysqlrepo.APIKey{
		ID:           id,
		Username:     p.Username,
		Email:        p.Email,
		DisplayName:  p.DisplayName,
		Organization: p.Organization,
		Phone:        p.Phone,
		Remark:       p.Remark,
		Name:         p.Name,
		RateLimitRPM: p.RateLimitRPM,
		RateLimitRPS: p.RateLimitRPS,
		Enabled:      true,
	}, nil
}

func (f *fakeUserStore) SetAPIKeyEnabled(_ context.Context, id int64, enabled bool) (mysqlrepo.APIKey, error) {
	f.enabled = enabled
	return mysqlrepo.APIKey{ID: id, Name: "dev", Enabled: enabled}, nil
}

var _ UserStore = (*fakeUserStore)(nil)

type fakeSettingsStore struct {
	snapshot SettingsSnapshot
	updated  SettingsUpdate
}

func (f *fakeSettingsStore) Snapshot(context.Context) (SettingsSnapshot, error) {
	return f.snapshot, nil
}

func (f *fakeSettingsStore) Update(_ context.Context, update SettingsUpdate) (SettingsSnapshot, error) {
	f.updated = update
	f.snapshot.UpstreamBaseURL = update.UpstreamBaseURL
	f.snapshot.UpstreamConcurrencyLimit = update.UpstreamConcurrencyLimit
	f.snapshot.ImageRetentionDays = update.ImageRetentionDays
	return f.snapshot, nil
}

func decodeJSON[T any](t *testing.T, body *bytes.Buffer) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(body.Bytes(), &out); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	return out
}
