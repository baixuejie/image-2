package upstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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

type GenerateRequest struct {
	Model        string `json:"model"`
	Prompt       string `json:"prompt"`
	N            int    `json:"n"`
	Size         string `json:"size,omitempty"`
	Quality      string `json:"quality,omitempty"`
	Background   string `json:"background,omitempty"`
	OutputFormat string `json:"output_format,omitempty"`
}

type GenerateResponse struct {
	Created int64
	Images  [][]byte
}

type wireResponse struct {
	Created int64 `json:"created"`
	Data    []struct {
		B64JSON string `json:"b64_json"`
	} `json:"data"`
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
	out := &GenerateResponse{Created: wire.Created}
	for i, item := range wire.Data {
		decoded, err := base64.StdEncoding.DecodeString(item.B64JSON)
		if err != nil {
			return nil, fmt.Errorf("decode b64 #%d: %w", i, err)
		}
		out.Images = append(out.Images, decoded)
	}
	return out, nil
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
