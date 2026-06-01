package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
)

type taskRepo interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
	UpdateRunning(ctx context.Context, id task.TaskID, startedAt time.Time) error
	UpdateSuccess(ctx context.Context, id task.TaskID, resultJSON []byte, finishedAt time.Time) error
	UpdateFailed(ctx context.Context, id task.TaskID, errorJSON []byte, finishedAt time.Time) error
}

type fileRepo interface {
	Insert(ctx context.Context, f *mysqlrepo.File) error
}

type localStore interface {
	Save(ctx context.Context, fileID task.FileID, ext string, content io.Reader) (string, int64, error)
}

type upstreamClient interface {
	Generate(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error)
	Edit(ctx context.Context, req upstream.EditRequest) (*upstream.GenerateResponse, error)
}

type upstreamKeyedClient interface {
	WithAPIKey(apiKey string) upstreamClient
}

type upstreamKeyFinder interface {
	GetByID(ctx context.Context, id int64) (mysqlrepo.APIKey, error)
}

type upstreamLimiter interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realClock struct{}

func (realClock) Now() time.Time        { return time.Now() }
func (realClock) Sleep(d time.Duration) { time.Sleep(d) }

// CallbackEnqueuer is the subset of queue.Producer used to publish a callback
// job on the dedicated callback stream. Implemented by *queue.Producer.
type CallbackEnqueuer interface {
	Publish(ctx context.Context, taskID string) (string, error)
}

type Processor struct {
	Tasks         taskRepo
	Files         fileRepo
	Store         localStore
	Upstream      upstreamClient
	UpstreamKeys  upstreamKeyFinder
	Clock         Clock
	FileURLPrefix string
	MaxRetries    int
	Backoffs      []time.Duration
	CallbackEnq   CallbackEnqueuer
	UpstreamLimit upstreamLimiter
}

func NewProcessor(tasks taskRepo, files fileRepo, store localStore, up upstreamClient, fileURLPrefix string) *Processor {
	return &Processor{
		Tasks:         tasks,
		Files:         files,
		Store:         store,
		Upstream:      up,
		Clock:         realClock{},
		FileURLPrefix: fileURLPrefix,
		MaxRetries:    2,
		Backoffs:      []time.Duration{5 * time.Second, 30 * time.Second},
	}
}

type editPayload struct {
	Model          string   `json:"model"`
	Prompt         string   `json:"prompt"`
	N              int      `json:"n"`
	Size           string   `json:"size,omitempty"`
	Quality        string   `json:"quality,omitempty"`
	Background     string   `json:"background,omitempty"`
	OutputFormat   string   `json:"output_format,omitempty"`
	ResponseFormat string   `json:"response_format,omitempty"`
	Images         []string `json:"images"`
	ImageMimes     []string `json:"image_mimes"`
	Mask           string   `json:"mask,omitempty"`
	MaskMime       string   `json:"mask_mime,omitempty"`
}

func (p *Processor) Process(ctx context.Context, id task.TaskID) error {
	t, err := p.Tasks.GetByID(ctx, id)
	if err != nil {
		return fmt.Errorf("get task: %w", err)
	}
	if err := p.Tasks.UpdateRunning(ctx, t.ID, p.Clock.Now()); err != nil {
		return fmt.Errorf("mark running: %w", err)
	}
	var procErr error
	switch t.Type {
	case task.TypeEdit:
		procErr = p.processEdit(ctx, t)
	default:
		procErr = p.processGeneration(ctx, t)
	}
	// Terminal state reached when procErr == nil. Phase 5 callbacks: enqueue
	// here so the dedicated callback worker can pick it up. Publish failures
	// are logged-and-ignored — durability is owned by MySQL terminal state,
	// the callback queue is reapable independently.
	if procErr == nil && t.CallbackURL != "" && p.CallbackEnq != nil {
		if _, err := p.CallbackEnq.Publish(ctx, string(t.ID)); err != nil {
			// best-effort; intentionally swallowed
			_ = err
		}
	}
	return procErr
}

func (p *Processor) processGeneration(ctx context.Context, t *task.Task) error {
	var req upstream.GenerateRequest
	if err := json.Unmarshal(t.RequestPayload, &req); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if req.N == 0 {
		req.N = 1
	}
	// response_format isn't part of the upstream wire request — it lives
	// alongside the rest of the user payload. Pluck it out separately.
	var rf struct {
		ResponseFormat string `json:"response_format"`
	}
	_ = json.Unmarshal(t.RequestPayload, &rf)

	resp, err := p.callWithRetry(ctx, t.APIKeyID, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	return p.persistResult(ctx, t.ID, req.OutputFormat, rf.ResponseFormat, resp)
}

func (p *Processor) processEdit(ctx context.Context, t *task.Task) error {
	var ep editPayload
	if err := json.Unmarshal(t.RequestPayload, &ep); err != nil {
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"type": "invalid_request_error", "code": "invalid_request",
				"message": "stored request payload is invalid: " + err.Error(),
			},
		})
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	if ep.N == 0 {
		ep.N = 1
	}
	images := make([][]byte, 0, len(ep.Images))
	for i, b64 := range ep.Images {
		decoded, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "invalid_request_error", "code": "invalid_request",
					"message": fmt.Sprintf("decode image #%d: %s", i, err.Error()),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		images = append(images, decoded)
	}
	var mask []byte
	if ep.Mask != "" {
		decoded, err := base64.StdEncoding.DecodeString(ep.Mask)
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "invalid_request_error", "code": "invalid_request",
					"message": "decode mask: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		mask = decoded
	}

	req := upstream.EditRequest{
		Model: ep.Model, Prompt: ep.Prompt, N: ep.N, Size: ep.Size,
		Quality: ep.Quality, Background: ep.Background, OutputFormat: ep.OutputFormat,
		Images: images, ImageMimes: ep.ImageMimes, Mask: mask, MaskMime: ep.MaskMime,
	}
	resp, err := p.callEditWithRetry(ctx, t.APIKeyID, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}
	return p.persistResult(ctx, t.ID, ep.OutputFormat, ep.ResponseFormat, resp)
}

func (p *Processor) persistResult(ctx context.Context, taskID task.TaskID, outputFormat, responseFormat string, resp *upstream.GenerateResponse) error {
	wantB64 := responseFormat == "b64_json"
	data := make([]map[string]any, 0, len(resp.Images))
	for i, img := range resp.Images {
		if wantB64 {
			data = append(data, map[string]any{
				"b64_json": base64.StdEncoding.EncodeToString(img),
			})
			continue
		}
		fid := task.NewFileID()
		ext := pickExt(outputFormat)
		path, size, err := p.Store.Save(ctx, fid, ext, bytesReader(img))
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to persist image: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, taskID, body, p.Clock.Now())
			return nil
		}
		if err := p.Files.Insert(ctx, &mysqlrepo.File{
			FileID:      fid,
			TaskID:      taskID,
			IndexInTask: i,
			LocalPath:   path,
			MimeType:    mimeFor(ext),
			SizeBytes:   size,
			CreatedAt:   p.Clock.Now(),
		}); err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to record file: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, taskID, body, p.Clock.Now())
			return nil
		}
		data = append(data, map[string]any{"url": p.FileURLPrefix + "/" + string(fid)})
	}
	envelope := map[string]any{
		"created": resp.Created,
		"data":    data,
	}
	if len(resp.Usage) > 0 {
		envelope["usage"] = json.RawMessage(resp.Usage)
	}
	resultJSON, _ := json.Marshal(envelope)
	return p.Tasks.UpdateSuccess(ctx, taskID, resultJSON, p.Clock.Now())
}

func (p *Processor) callWithRetry(ctx context.Context, upstreamKeyID int64, req upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		var resp *upstream.GenerateResponse
		err := p.withUpstreamLimit(ctx, func(ctx context.Context) error {
			var callErr error
			client, err := p.upstreamForTask(ctx, upstreamKeyID)
			if err != nil {
				return err
			}
			resp, callErr = client.Generate(ctx, req)
			return callErr
		})
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func (p *Processor) callEditWithRetry(ctx context.Context, upstreamKeyID int64, req upstream.EditRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		var resp *upstream.GenerateResponse
		err := p.withUpstreamLimit(ctx, func(ctx context.Context) error {
			var callErr error
			client, err := p.upstreamForTask(ctx, upstreamKeyID)
			if err != nil {
				return err
			}
			resp, callErr = client.Edit(ctx, req)
			return callErr
		})
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if errors.Is(err, upstream.Err4xx) {
			return nil, err
		}
		if !errors.Is(err, upstream.Err5xx) && !errors.Is(err, upstream.ErrTimeout) {
			return nil, err
		}
		if attempt >= p.MaxRetries {
			break
		}
		wait := p.Backoffs[minInt(attempt, len(p.Backoffs)-1)]
		p.Clock.Sleep(wait)
	}
	return nil, lastErr
}

func (p *Processor) withUpstreamLimit(ctx context.Context, fn func(context.Context) error) error {
	if p.UpstreamLimit == nil {
		return fn(ctx)
	}
	return p.UpstreamLimit.Do(ctx, fn)
}

func (p *Processor) upstreamForTask(ctx context.Context, upstreamKeyID int64) (upstreamClient, error) {
	if p.UpstreamKeys == nil || upstreamKeyID == 0 {
		return p.Upstream, nil
	}
	key, err := p.UpstreamKeys.GetByID(ctx, upstreamKeyID)
	if err != nil {
		return nil, err
	}
	if !key.Enabled || key.UpstreamKey == "" {
		return nil, fmt.Errorf("upstream api key unavailable")
	}
	keyed, ok := p.Upstream.(upstreamKeyedClient)
	if !ok {
		return p.Upstream, nil
	}
	return keyed.WithAPIKey(key.UpstreamKey), nil
}

func buildErrorPayload(err error) []byte {
	typeStr := "server_error"
	code := "upstream_error"
	if errors.Is(err, upstream.Err4xx) {
		typeStr = "invalid_request_error"
	}
	if errors.Is(err, upstream.ErrTimeout) {
		code = "upstream_timeout"
	}
	body, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"type":    typeStr,
			"code":    code,
			"message": err.Error(),
		},
	})
	return body
}

func pickExt(out string) string {
	switch out {
	case "jpeg", "jpg":
		return "jpg"
	case "webp":
		return "webp"
	default:
		return "png"
	}
}

func mimeFor(ext string) string {
	switch ext {
	case "jpg":
		return "image/jpeg"
	case "webp":
		return "image/webp"
	default:
		return "image/png"
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
