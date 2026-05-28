package worker

import (
	"context"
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
}

type Clock interface {
	Now() time.Time
	Sleep(d time.Duration)
}

type realClock struct{}

func (realClock) Now() time.Time        { return time.Now() }
func (realClock) Sleep(d time.Duration) { time.Sleep(d) }

type Processor struct {
	Tasks         taskRepo
	Files         fileRepo
	Store         localStore
	Upstream      upstreamClient
	Clock         Clock
	FileURLPrefix string
	MaxRetries    int
	Backoffs      []time.Duration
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

func (p *Processor) Process(ctx context.Context, id task.TaskID) error {
	t, err := p.Tasks.GetByID(ctx, id)
	if err != nil {
		return fmt.Errorf("get task: %w", err)
	}
	if err := p.Tasks.UpdateRunning(ctx, t.ID, p.Clock.Now()); err != nil {
		return fmt.Errorf("mark running: %w", err)
	}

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

	resp, err := p.callWithRetry(ctx, req)
	if err != nil {
		body := buildErrorPayload(err)
		_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
		return nil
	}

	data := make([]map[string]any, 0, len(resp.Images))
	for i, img := range resp.Images {
		fid := task.NewFileID()
		ext := pickExt(req.OutputFormat)
		path, size, err := p.Store.Save(ctx, fid, ext, bytesReader(img))
		if err != nil {
			body, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type": "server_error", "code": "internal_error",
					"message": "failed to persist image: " + err.Error(),
				},
			})
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		if err := p.Files.Insert(ctx, &mysqlrepo.File{
			FileID:      fid,
			TaskID:      t.ID,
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
			_ = p.Tasks.UpdateFailed(ctx, t.ID, body, p.Clock.Now())
			return nil
		}
		data = append(data, map[string]any{"url": p.FileURLPrefix + "/" + string(fid)})
	}

	resultJSON, _ := json.Marshal(map[string]any{
		"created": resp.Created,
		"data":    data,
	})
	return p.Tasks.UpdateSuccess(ctx, t.ID, resultJSON, p.Clock.Now())
}

func (p *Processor) callWithRetry(ctx context.Context, req upstream.GenerateRequest) (*upstream.GenerateResponse, error) {
	var lastErr error
	for attempt := 0; attempt <= p.MaxRetries; attempt++ {
		resp, err := p.Upstream.Generate(ctx, req)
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
