package admin

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/mail"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
)

const sessionCookieName = "image2_admin_session"

type Config struct {
	Username      string
	Password      string
	SessionSecret string
	StaticDir     string
}

type SettingsSnapshot struct {
	UpstreamBaseURL          string `json:"upstream_base_url"`
	UpstreamConcurrencyLimit int    `json:"upstream_concurrency_limit"`
	ImageRetentionDays       int    `json:"image_retention_days"`
}

type SettingsUpdate struct {
	UpstreamBaseURL          string `json:"upstream_base_url"`
	UpstreamConcurrencyLimit int    `json:"upstream_concurrency_limit"`
	ImageRetentionDays       int    `json:"image_retention_days"`
}

type UserStore interface {
	ListAPIKeys(ctx context.Context) ([]mysqlrepo.APIKey, error)
	CreateAPIKey(ctx context.Context, p mysqlrepo.CreateAPIKeyParams) (mysqlrepo.APIKey, error)
	UpdateAPIKey(ctx context.Context, id int64, p mysqlrepo.UpdateAPIKeyParams) (mysqlrepo.APIKey, error)
	SetAPIKeyEnabled(ctx context.Context, id int64, enabled bool) (mysqlrepo.APIKey, error)
}

type SettingsStore interface {
	Snapshot(ctx context.Context) (SettingsSnapshot, error)
	Update(ctx context.Context, update SettingsUpdate) (SettingsSnapshot, error)
}

type Server struct {
	cfg       Config
	users     UserStore
	logs      *LogBuffer
	settings  SettingsStore
	static    http.Handler
	sessionID string
}

func New(cfg Config, users UserStore, logs *LogBuffer, settings SettingsStore) *Server {
	if cfg.Username == "" {
		cfg.Username = "admin"
	}
	if cfg.Password == "" {
		cfg.Password = "admin123"
	}
	if cfg.SessionSecret == "" {
		cfg.SessionSecret = randomSecret()
	}
	if cfg.StaticDir == "" {
		cfg.StaticDir = "web/admin/dist"
	}
	if logs == nil {
		logs = NewLogBuffer(500)
	}
	return &Server{
		cfg:       cfg,
		users:     users,
		logs:      logs,
		settings:  settings,
		static:    http.FileServer(http.Dir(cfg.StaticDir)),
		sessionID: randomSecret(),
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/admin/api/") {
		s.serveAPI(w, r)
		return
	}
	s.serveStatic(w, r)
}

func (s *Server) serveAPI(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/admin/api/guide":
		writeJSON(w, http.StatusOK, guidePayload())
	case r.Method == http.MethodPost && r.URL.Path == "/admin/api/login":
		s.handleLogin(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/admin/api/logout":
		s.handleLogout(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/admin/api/session":
		writeJSON(w, http.StatusOK, map[string]bool{"authenticated": s.isAuthenticated(r)})
	case !s.isAuthenticated(r):
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
	case r.Method == http.MethodGet && r.URL.Path == "/admin/api/users":
		s.handleListUsers(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/admin/api/users":
		s.handleCreateUser(w, r)
	case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/admin/api/users/"):
		s.handleUpdateUser(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/admin/api/users/"):
		s.handleUserState(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/admin/api/logs":
		s.handleLogs(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/admin/api/settings":
		s.handleGetSettings(w, r)
	case r.Method == http.MethodPut && r.URL.Path == "/admin/api/settings":
		s.handleUpdateSettings(w, r)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
	}
}

func guidePayload() map[string]any {
	docs := []map[string]any{
		{
			"id":    "overview",
			"title": "接入概览",
			"body":  "Images API 提供异步文生图和图生图能力。创建任务接口会立即返回 task_id 和 pending 状态，客户端通过任务查询接口轮询结果，或配置回调在任务结束后接收通知。",
			"items": []string{
				"业务接口统一使用 /v1 前缀。",
				"业务接口不需要携带本服务 API Key，也不需要 Authorization 请求头。",
				"生成结果中的 url 指向 /v1/files/{file_id}，文件默认保留 3 天，管理员可在系统设置中调整。",
			},
		},
		{
			"id":    "upstream-key",
			"title": "上游 API Key",
			"body":  "管理员在用户维护页面添加的是上游 API Key。业务客户端调用 image-2 时不需要传 Key；后台 worker 从已启用的上游 Key 中选择一个，在调用上游图片服务时使用。",
			"items": []string{
				"上游 API Key 不会在用户列表中回显明文。",
				"系统设置页面只配置上游地址、上游并发限制和图片保留天数，不配置 API Key。",
				"如果没有已启用的上游 API Key，新建图片任务会失败，管理员需要先在用户维护页面添加并启用 Key。",
			},
		},
		{
			"id":     "generations",
			"title":  "文生图",
			"method": "POST",
			"path":   "/v1/images/generations",
			"body":   "Content-Type 为 application/json。必填 prompt；可选 model、n、size、quality、background、output_format、response_format、style、user。",
			"items": []string{
				"prompt：图片生成提示词，必填，最长 4000 字符。",
				"n：生成数量，默认 1，范围 1-10。",
				"size：默认 1024x1024，可选 1024x1024、1024x1536、1536x1024、auto。",
				"response_format：需要下载 URL 时使用默认行为；如请求 b64_json，则服务不会落地保存文件。",
			},
			"code": `curl -X POST http://127.0.0.1:8080/v1/images/generations \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-image-2","prompt":"一张干净的产品照片","n":1,"size":"1024x1024"}'`,
		},
		{
			"id":     "edits",
			"title":  "图生图",
			"method": "POST",
			"path":   "/v1/images/edits",
			"body":   "Content-Type 为 multipart/form-data。必填 prompt 和 image 文件字段；可选 mask、model、n、size、quality、background、output_format、response_format。",
			"items": []string{
				"image：支持 1-10 张 PNG/JPEG/WEBP，每张最大 10MB。",
				"mask：可选遮罩图，支持 PNG/JPEG/WEBP，最大 10MB。",
				"prompt、n、size 的规则与文生图一致。",
			},
			"code": `curl -X POST http://127.0.0.1:8080/v1/images/edits \
  -F "prompt=把背景改成白色摄影棚" \
  -F "image=@input.png" \
  -F "size=1024x1024"`,
		},
		{
			"id":    "tasks",
			"title": "查询任务和下载文件",
			"body":  "提交文生图或图生图后，使用 GET /v1/tasks/{task_id} 查询任务状态。状态包括 pending、running、success、failed。",
			"items": []string{
				"success：result_payload.data 中会包含生成文件 URL。",
				"failed：error_payload 中会包含 type、code、message。",
				"下载图片使用 GET /v1/files/{file_id}，不需要 Authorization 请求头。",
				"图片过期、文件不存在或所属任务已清理都会返回 file_not_found，避免泄露文件存在性。",
			},
			"code": `curl http://127.0.0.1:8080/v1/tasks/{task_id}
curl -L http://127.0.0.1:8080/v1/files/{file_id} -o image.png`,
		},
		{
			"id":    "callback",
			"title": "回调",
			"body":  "提交任务时可传 X-Callback-Url 和 X-Callback-Secret 请求头。任务进入 success 或 failed 终态后，服务会异步发送回调。",
			"items": []string{
				"X-Callback-Url：接收任务终态通知的 HTTP/HTTPS 地址。",
				"X-Callback-Secret：用于生成回调签名，生产环境建议同时设置 IMAGE2_SECRET_KEY 加密保存。",
				"不允许 loopback、内网、link-local 等 SSRF 风险地址。",
			},
		},
	}
	errors := []map[string]any{
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_request", "description": "请求体格式错误，例如 JSON 或 multipart 解析失败。", "action": "检查 Content-Type 和请求体格式。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_prompt", "description": "prompt 缺失或超过 4000 字符。", "action": "传入非空 prompt，并控制长度。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_n", "description": "n 不在 1-10 范围内。", "action": "将 n 设置为 1 到 10。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_size", "description": "size 不受支持。", "action": "使用 1024x1024、1024x1536、1536x1024 或 auto。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_image", "description": "图生图 image 数量错误、文件过大或读取失败。", "action": "上传 1-10 张图片，每张不超过 10MB。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_image_type", "description": "image 文件类型不支持或声明类型与实际内容不一致。", "action": "上传有效 PNG、JPEG 或 WEBP 文件。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_mask", "description": "mask 文件过大或读取失败。", "action": "确认 mask 文件可读且不超过 10MB。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_mask_type", "description": "mask 文件类型不支持或声明类型与实际内容不一致。", "action": "上传有效 PNG、JPEG 或 WEBP 遮罩文件。"},
		{"http_status": 400, "type": "invalid_request_error", "code": "invalid_callback_url", "description": "回调地址不允许访问，通常是协议不支持或命中 SSRF 防护。", "action": "使用公网可访问的 HTTP/HTTPS 回调地址。"},
		{"http_status": 404, "type": "not_found_error", "code": "task_not_found", "description": "任务不存在或已清理。", "action": "检查 task_id 是否正确，并确认任务未被清理。"},
		{"http_status": 404, "type": "not_found_error", "code": "file_not_found", "description": "文件不存在、所属任务已清理或图片已过期。", "action": "确认 file_id 和图片保留时间。"},
		{"http_status": 500, "type": "server_error", "code": "internal_error", "description": "服务内部错误、存储失败或上游调用失败。", "action": "查看管理后台日志，并检查上游配置。"},
	}
	sections := make([]map[string]string, 0, len(docs))
	for _, doc := range docs {
		sections = append(sections, map[string]string{
			"title": doc["title"].(string),
			"body":  doc["body"].(string),
		})
	}
	return map[string]any{
		"title":    "Images API 集成指导",
		"subtitle": "面向业务接入方的异步图片生成接口文档",
		"docs":     docs,
		"errors":   errors,
		"sections": sections,
	}
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	if in.Username != s.cfg.Username || in.Password != s.cfg.Password {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid_credentials"})
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    s.signSession(),
		Path:     "/admin",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Expires:  time.Now().Add(24 * time.Hour),
	})
	writeJSON(w, http.StatusOK, map[string]bool{"authenticated": true})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{Name: sessionCookieName, Value: "", Path: "/admin", HttpOnly: true, MaxAge: -1})
	writeJSON(w, http.StatusOK, map[string]bool{"authenticated": false})
}

func (s *Server) handleListUsers(w http.ResponseWriter, r *http.Request) {
	users, err := s.users.ListAPIKeys(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "list_users_failed"})
		return
	}
	for i := range users {
		redactUser(&users[i])
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (s *Server) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name         string `json:"name"`
		Username     string `json:"username"`
		Email        string `json:"email"`
		DisplayName  string `json:"display_name"`
		Organization string `json:"organization"`
		Phone        string `json:"phone"`
		Remark       string `json:"remark"`
		APIKey       string `json:"api_key"`
		RateLimitRPM int    `json:"rate_limit_rpm"`
		RateLimitRPS int    `json:"rate_limit_rps"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	in.Name = strings.TrimSpace(in.Name)
	in.Username = strings.TrimSpace(in.Username)
	in.Email = strings.TrimSpace(in.Email)
	in.DisplayName = strings.TrimSpace(in.DisplayName)
	in.Organization = strings.TrimSpace(in.Organization)
	in.Phone = strings.TrimSpace(in.Phone)
	in.Remark = strings.TrimSpace(in.Remark)
	in.APIKey = strings.TrimSpace(in.APIKey)
	if in.Username == "" {
		in.Username = in.Name
	}
	if in.Name == "" {
		in.Name = firstNonEmpty(in.DisplayName, in.Username)
	}
	if in.Username == "" || in.APIKey == "" || in.RateLimitRPM <= 0 || in.RateLimitRPS <= 0 || !validOptionalEmail(in.Email) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_user"})
		return
	}
	sum := sha256.Sum256([]byte(in.APIKey))
	user, err := s.users.CreateAPIKey(r.Context(), mysqlrepo.CreateAPIKeyParams{
		KeyHash:      hex.EncodeToString(sum[:]),
		UpstreamKey:  in.APIKey,
		Username:     in.Username,
		Email:        in.Email,
		DisplayName:  in.DisplayName,
		Organization: in.Organization,
		Phone:        in.Phone,
		Remark:       in.Remark,
		Name:         in.Name,
		RateLimitRPM: in.RateLimitRPM,
		RateLimitRPS: in.RateLimitRPS,
		Enabled:      true,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "create_user_failed"})
		return
	}
	redactUser(&user)
	writeJSON(w, http.StatusCreated, map[string]any{"user": user})
}

func (s *Server) handleUpdateUser(w http.ResponseWriter, r *http.Request) {
	id, err := userIDFromPath(r.URL.Path, "")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_user_id"})
		return
	}
	var in struct {
		Name         string `json:"name"`
		Username     string `json:"username"`
		Email        string `json:"email"`
		DisplayName  string `json:"display_name"`
		Organization string `json:"organization"`
		Phone        string `json:"phone"`
		Remark       string `json:"remark"`
		RateLimitRPM int    `json:"rate_limit_rpm"`
		RateLimitRPS int    `json:"rate_limit_rps"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	in.Name = strings.TrimSpace(in.Name)
	in.Username = strings.TrimSpace(in.Username)
	in.Email = strings.TrimSpace(in.Email)
	in.DisplayName = strings.TrimSpace(in.DisplayName)
	in.Organization = strings.TrimSpace(in.Organization)
	in.Phone = strings.TrimSpace(in.Phone)
	in.Remark = strings.TrimSpace(in.Remark)
	if in.Username == "" {
		in.Username = in.Name
	}
	if in.Name == "" {
		in.Name = firstNonEmpty(in.DisplayName, in.Username)
	}
	if in.Username == "" || in.RateLimitRPM <= 0 || in.RateLimitRPS <= 0 || !validOptionalEmail(in.Email) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_user"})
		return
	}
	user, err := s.users.UpdateAPIKey(r.Context(), id, mysqlrepo.UpdateAPIKeyParams{
		Username:     in.Username,
		Email:        in.Email,
		DisplayName:  in.DisplayName,
		Organization: in.Organization,
		Phone:        in.Phone,
		Remark:       in.Remark,
		Name:         in.Name,
		RateLimitRPM: in.RateLimitRPM,
		RateLimitRPS: in.RateLimitRPS,
	})
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, mysqlrepo.ErrAPIKeyNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": "update_user_failed"})
		return
	}
	redactUser(&user)
	writeJSON(w, http.StatusOK, map[string]any{"user": user})
}

func (s *Server) handleUserState(w http.ResponseWriter, r *http.Request) {
	enable := strings.HasSuffix(r.URL.Path, "/enable")
	disable := strings.HasSuffix(r.URL.Path, "/disable")
	if !enable && !disable {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	suffix := "/enable"
	if disable {
		suffix = "/disable"
	}
	id, err := userIDFromPath(r.URL.Path, suffix)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_user_id"})
		return
	}
	user, err := s.users.SetAPIKeyEnabled(r.Context(), id, enable)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, mysqlrepo.ErrAPIKeyNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": "set_user_state_failed"})
		return
	}
	redactUser(&user)
	writeJSON(w, http.StatusOK, map[string]any{"user": user})
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	entries := s.logs.List(r.URL.Query().Get("level"), r.URL.Query().Get("q"), limit)
	writeJSON(w, http.StatusOK, map[string]any{"logs": entries})
}

func (s *Server) handleGetSettings(w http.ResponseWriter, r *http.Request) {
	if s.settings == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "settings_unavailable"})
		return
	}
	snapshot, err := s.settings.Snapshot(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "get_settings_failed"})
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func (s *Server) handleUpdateSettings(w http.ResponseWriter, r *http.Request) {
	if s.settings == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "settings_unavailable"})
		return
	}
	var in SettingsUpdate
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}
	snapshot, err := s.settings.Update(r.Context(), in)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "update_settings_failed"})
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func (s *Server) isAuthenticated(r *http.Request) bool {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil || cookie.Value == "" {
		return false
	}
	return hmac.Equal([]byte(cookie.Value), []byte(s.signSession()))
}

func (s *Server) signSession() string {
	mac := hmac.New(sha256.New, []byte(s.cfg.SessionSecret))
	_, _ = mac.Write([]byte(s.sessionID))
	return s.sessionID + "." + hex.EncodeToString(mac.Sum(nil))
}

func (s *Server) serveStatic(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/" {
		http.Redirect(w, r, "/admin", http.StatusFound)
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/admin") {
		http.NotFound(w, r)
		return
	}
	filePath := strings.TrimPrefix(r.URL.Path, "/admin")
	if filePath == "" || filePath == "/" {
		s.serveIndex(w, r)
		return
	}
	if strings.Contains(path.Base(filePath), ".") {
		r2 := r.Clone(r.Context())
		r2.URL.Path = filePath
		s.static.ServeHTTP(w, r2)
		return
	}
	s.serveIndex(w, r)
}

func (s *Server) serveIndex(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, path.Join(s.cfg.StaticDir, "index.html"))
}

func userIDFromPath(rawPath, suffix string) (int64, error) {
	trimmed := strings.TrimPrefix(rawPath, "/admin/api/users/")
	if suffix != "" {
		trimmed = strings.TrimSuffix(trimmed, suffix)
	}
	trimmed = strings.Trim(trimmed, "/")
	return strconv.ParseInt(trimmed, 10, 64)
}

func redactUser(user *mysqlrepo.APIKey) {
	user.UpstreamKey = ""
}

func validOptionalEmail(email string) bool {
	if email == "" {
		return true
	}
	addr, err := mail.ParseAddress(email)
	return err == nil && addr.Address == email
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func randomSecret() string {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

func StaticDirExists(dir string) bool {
	info, err := os.Stat(dir)
	return err == nil && info.IsDir()
}
