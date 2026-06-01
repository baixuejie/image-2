package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

// pngBytes is a minimal valid PNG (1x1 transparent) so http.DetectContentType
// returns "image/png". The IHDR + IDAT + IEND layout is intentionally minimal.
var pngBytes = []byte{
	0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
	0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
	0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
	0x08, 0x06, 0x00, 0x00, 0x00, 0x1F, 0x15, 0xC4,
	0x89, 0x00, 0x00, 0x00, 0x0A, 0x49, 0x44, 0x41,
	0x54, 0x78, 0x9C, 0x63, 0x00, 0x01, 0x00, 0x00,
	0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00,
	0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE,
	0x42, 0x60, 0x82,
}

func writeImagePart(t *testing.T, mw *multipart.Writer, field, filename, ct string, data []byte) {
	t.Helper()
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="`+field+`"; filename="`+filename+`"`)
	h.Set("Content-Type", ct)
	pw, err := mw.CreatePart(h)
	if err != nil {
		t.Fatalf("create part: %v", err)
	}
	if _, err := pw.Write(data); err != nil {
		t.Fatalf("write part: %v", err)
	}
}

func TestEditHandler_OK(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_e", Status: task.StatusPending}}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("model", "gpt-image-2"); err != nil {
		t.Fatalf("model: %v", err)
	}
	if err := mw.WriteField("prompt", "make it shiny"); err != nil {
		t.Fatalf("prompt: %v", err)
	}
	if err := mw.WriteField("n", "1"); err != nil {
		t.Fatalf("n: %v", err)
	}
	if err := mw.WriteField("size", "1024x1024"); err != nil {
		t.Fatalf("size: %v", err)
	}
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	writeImagePart(t, mw, "mask", "m.png", "image/png", pngBytes)
	if err := mw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Callback-Url", "https://hook.example.com/cb")
	req.Header.Set("X-Callback-Secret", "shh")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != 202 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"task_id":"img_e"`) {
		t.Fatalf("body=%s", w.Body.String())
	}
	if svc.gotReq.Type != task.TypeEdit {
		t.Errorf("type wrong: %v", svc.gotReq.Type)
	}
	if svc.gotReq.APIKeyID != 0 {
		t.Errorf("api key id should not be required at request edge: %+v", svc.gotReq)
	}
	if svc.gotReq.CallbackURL != "https://hook.example.com/cb" || svc.gotReq.CallbackSecret != "shh" {
		t.Errorf("callback not propagated: %+v", svc.gotReq)
	}
	if guard.got != "https://hook.example.com/cb" {
		t.Errorf("guard not invoked: got=%q", guard.got)
	}

	var got map[string]any
	if err := json.Unmarshal(svc.gotReq.RequestPayload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	images, ok := got["images"].([]any)
	if !ok || len(images) != 1 {
		t.Fatalf("images = %v", got["images"])
	}
	decoded, err := base64.StdEncoding.DecodeString(images[0].(string))
	if err != nil {
		t.Fatalf("b64 decode: %v", err)
	}
	if !bytes.Equal(decoded, pngBytes) {
		t.Fatalf("image bytes round-trip mismatch")
	}
	if got["mask"].(string) == "" {
		t.Errorf("mask missing in payload")
	}
	if mimes, _ := got["image_mimes"].([]any); len(mimes) != 1 || mimes[0].(string) != "image/png" {
		t.Errorf("image_mimes = %v", got["image_mimes"])
	}
	if got["mask_mime"].(string) != "image/png" {
		t.Errorf("mask_mime = %v", got["mask_mime"])
	}
}

func TestEditHandler_RejectsMissingPrompt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("model", "gpt-image-2")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_prompt") {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestEditHandler_RejectsBadMime(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{}
	guard := &stubGuard{}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("prompt", "x")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.txt", "text/plain", []byte("not an image"))
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_image_type") {
		t.Fatalf("body=%s", w.Body.String())
	}
}

func TestEditHandler_RejectsInvalidCallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubService{out: &task.Task{ID: "img_e", Status: task.StatusPending}}
	guard := &stubGuard{err: errors.New("nope")}
	r := gin.New()
	r.Use(injectAPIKey(11))
	r.POST("/v1/images/edits", EditHandler(svc, guard))

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("prompt", "x")
	_ = mw.WriteField("n", "1")
	writeImagePart(t, mw, "image", "x.png", "image/png", pngBytes)
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Callback-Url", "http://192.168.1.1/cb")

	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "invalid_callback_url") {
		t.Fatalf("body should mention invalid_callback_url: %s", w.Body.String())
	}
	if guard.got != "http://192.168.1.1/cb" {
		t.Fatalf("guard not invoked: %q", guard.got)
	}
}
