package upstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"time"
)

var (
	Err4xx     = errors.New("upstream: 4xx response")
	Err5xx     = errors.New("upstream: 5xx response")
	ErrTimeout = errors.New("upstream: timeout")
)

type HTTPError struct {
	StatusCode int
	Body       []byte
	Wrapped    error
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("upstream http %d: %s", e.StatusCode, truncate(e.Body))
}

func (e *HTTPError) Unwrap() error { return e.Wrapped }

func truncate(b []byte) string {
	if len(b) > 200 {
		return string(b[:200]) + "..."
	}
	return string(b)
}

type Client struct {
	baseURL string
	apiKey  string
	hc      *http.Client
}

func New(baseURL, apiKey string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		hc:      &http.Client{Timeout: timeout},
	}
}

func (c *Client) WithAPIKey(apiKey string) *Client {
	cp := *c
	cp.apiKey = apiKey
	return &cp
}

type GenerateRequest struct {
	Model        string `json:"model"`
	Prompt       string `json:"prompt"`
	N            int    `json:"n"`
	Size         string `json:"size,omitempty"`
	Quality      string `json:"quality,omitempty"`
	Background   string `json:"background,omitempty"`
	OutputFormat string `json:"output_format,omitempty"`
}

type EditRequest struct {
	Model        string
	Prompt       string
	N            int
	Size         string
	Quality      string
	Background   string
	OutputFormat string
	Images       [][]byte
	ImageMimes   []string
	Mask         []byte
	MaskMime     string
}

type GenerateResponse struct {
	Created int64
	Images  [][]byte
	// Usage is the verbatim "usage" object from upstream (token accounting).
	// Empty when upstream omits it; passed through unchanged so the success
	// envelope keeps the OpenAI-shape structure {total_tokens, input_tokens,
	// output_tokens, input_tokens_details:{...}} regardless of which fields
	// upstream chooses to include.
	Usage json.RawMessage
}

type wireResponse struct {
	Created int64 `json:"created"`
	Data    []struct {
		B64JSON string `json:"b64_json"`
	} `json:"data"`
	Usage json.RawMessage `json:"usage,omitempty"`
}

func (c *Client) Generate(ctx context.Context, req GenerateRequest) (*GenerateResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	endpoint, err := url.JoinPath(c.baseURL, "/v1/images/generations")
	if err != nil {
		return nil, fmt.Errorf("join url: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	return c.do(httpReq)
}

func (c *Client) Edit(ctx context.Context, req EditRequest) (*GenerateResponse, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	writeField := func(name, value string) error {
		if value == "" {
			return nil
		}
		return mw.WriteField(name, value)
	}
	if err := writeField("model", req.Model); err != nil {
		return nil, fmt.Errorf("write model: %w", err)
	}
	if err := mw.WriteField("prompt", req.Prompt); err != nil {
		return nil, fmt.Errorf("write prompt: %w", err)
	}
	if req.N == 0 {
		req.N = 1
	}
	if err := mw.WriteField("n", strconv.Itoa(req.N)); err != nil {
		return nil, fmt.Errorf("write n: %w", err)
	}
	if err := writeField("size", req.Size); err != nil {
		return nil, fmt.Errorf("write size: %w", err)
	}
	if err := writeField("quality", req.Quality); err != nil {
		return nil, fmt.Errorf("write quality: %w", err)
	}
	if err := writeField("background", req.Background); err != nil {
		return nil, fmt.Errorf("write background: %w", err)
	}
	if err := writeField("output_format", req.OutputFormat); err != nil {
		return nil, fmt.Errorf("write output_format: %w", err)
	}

	for i, img := range req.Images {
		mime := "image/png"
		if i < len(req.ImageMimes) && req.ImageMimes[i] != "" {
			mime = req.ImageMimes[i]
		}
		ext := extForMIME(mime)
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="image[]"; filename="image-%d.%s"`, i, ext))
		h.Set("Content-Type", mime)
		pw, err := mw.CreatePart(h)
		if err != nil {
			return nil, fmt.Errorf("part image %d: %w", i, err)
		}
		if _, err := pw.Write(img); err != nil {
			return nil, fmt.Errorf("write image %d: %w", i, err)
		}
	}
	if len(req.Mask) > 0 {
		mime := req.MaskMime
		if mime == "" {
			mime = "image/png"
		}
		ext := extForMIME(mime)
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="mask"; filename="mask.%s"`, ext))
		h.Set("Content-Type", mime)
		pw, err := mw.CreatePart(h)
		if err != nil {
			return nil, fmt.Errorf("part mask: %w", err)
		}
		if _, err := pw.Write(req.Mask); err != nil {
			return nil, fmt.Errorf("write mask: %w", err)
		}
	}
	if err := mw.Close(); err != nil {
		return nil, fmt.Errorf("close multipart: %w", err)
	}

	endpoint, err := url.JoinPath(c.baseURL, "/v1/images/edits")
	if err != nil {
		return nil, fmt.Errorf("join url: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	httpReq.Header.Set("Content-Type", mw.FormDataContentType())
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	return c.do(httpReq)
}

func (c *Client) do(httpReq *http.Request) (*GenerateResponse, error) {
	resp, err := c.hc.Do(httpReq)
	if err != nil {
		if isTimeout(err) {
			return nil, fmt.Errorf("%w: %s", ErrTimeout, err.Error())
		}
		return nil, fmt.Errorf("upstream do: %w", err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return decode(raw, resp.StatusCode)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: raw, Wrapped: Err4xx}
	default:
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: raw, Wrapped: Err5xx}
	}
}

func decode(raw []byte, status int) (*GenerateResponse, error) {
	var wire wireResponse
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, &HTTPError{StatusCode: status, Body: raw, Wrapped: fmt.Errorf("decode upstream: %w", err)}
	}
	out := &GenerateResponse{Created: wire.Created, Usage: wire.Usage}
	for i, item := range wire.Data {
		decoded, err := base64.StdEncoding.DecodeString(item.B64JSON)
		if err != nil {
			return nil, fmt.Errorf("decode b64 #%d: %w", i, err)
		}
		out.Images = append(out.Images, decoded)
	}
	return out, nil
}

func extForMIME(mime string) string {
	switch mime {
	case "image/jpeg":
		return "jpg"
	case "image/webp":
		return "webp"
	default:
		return "png"
	}
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	type timeoutErr interface{ Timeout() bool }
	var te timeoutErr
	if errors.As(err, &te) && te.Timeout() {
		return true
	}
	return false
}
