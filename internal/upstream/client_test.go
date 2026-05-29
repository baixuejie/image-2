package upstream

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestClient_Generate_OK(t *testing.T) {
	want := []byte("PNGBYTES-1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer up-key" {
			t.Errorf("missing auth header, got %q", r.Header.Get("Authorization"))
		}
		var body GenerateRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Prompt != "hi" || body.N != 1 {
			t.Errorf("unexpected body: %+v", body)
		}
		resp := map[string]any{
			"created": 1748428800,
			"data": []map[string]string{
				{"b64_json": base64.StdEncoding.EncodeToString(want)},
			},
			"usage": map[string]any{
				"total_tokens":  4096,
				"input_tokens":  256,
				"output_tokens": 3840,
				"input_tokens_details": map[string]any{
					"text_tokens":  256,
					"image_tokens": 0,
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	c := New(srv.URL, "up-key", 5*time.Second)
	got, err := c.Generate(context.Background(), GenerateRequest{
		Model: "gpt-image-2", Prompt: "hi", N: 1, Size: "1024x1024",
	})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if got.Created != 1748428800 || len(got.Images) != 1 || string(got.Images[0]) != string(want) {
		t.Fatalf("unexpected: %+v", got)
	}
	if len(got.Usage) == 0 {
		t.Fatalf("usage not propagated; got %+v", got)
	}
	var usage map[string]any
	if err := json.Unmarshal(got.Usage, &usage); err != nil {
		t.Fatalf("usage unmarshal: %v", err)
	}
	if int(usage["total_tokens"].(float64)) != 4096 {
		t.Errorf("total_tokens lost: %+v", usage)
	}
}

func TestClient_Generate_NoUsageField(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"created": 1,
			"data":    []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString([]byte("X"))}},
		})
	}))
	defer srv.Close()
	got, err := New(srv.URL, "k", time.Second).Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if len(got.Usage) != 0 {
		t.Errorf("usage should be empty when upstream omits it, got %s", got.Usage)
	}
}

func TestClient_Generate_4xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad"}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k", time.Second)
	_, err := c.Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if !errors.Is(err, Err4xx) {
		t.Fatalf("err = %v want Err4xx", err)
	}
	var he *HTTPError
	if !errors.As(err, &he) || he.StatusCode != 400 {
		t.Fatalf("expected HTTPError 400, got %v", err)
	}
}

func TestClient_Generate_5xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	c := New(srv.URL, "k", time.Second)
	_, err := c.Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if !errors.Is(err, Err5xx) {
		t.Fatalf("err = %v want Err5xx", err)
	}
}

func TestClient_Generate_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "k", 100*time.Millisecond)
	_, err := c.Generate(context.Background(), GenerateRequest{Prompt: "x", N: 1})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("err = %v want ErrTimeout", err)
	}
}

func TestClient_Edit_OK(t *testing.T) {
	wantOut := []byte("EDITEDPNG-1")
	var (
		seenPrompt string
		seenN      string
		seenImages [][]byte
		seenMask   []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer up-key" {
			t.Errorf("auth header = %q want Bearer up-key", got)
		}
		ct := r.Header.Get("Content-Type")
		if !strings.HasPrefix(ct, "multipart/form-data") {
			t.Errorf("content-type = %q want multipart/form-data...", ct)
		}
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			t.Errorf("parse multipart: %v", err)
		}
		seenPrompt = r.FormValue("prompt")
		seenN = r.FormValue("n")
		for _, fh := range r.MultipartForm.File["image[]"] {
			f, err := fh.Open()
			if err != nil {
				t.Errorf("open image part: %v", err)
				continue
			}
			b, _ := io.ReadAll(f)
			f.Close()
			seenImages = append(seenImages, b)
		}
		if mhs := r.MultipartForm.File["mask"]; len(mhs) == 1 {
			f, err := mhs[0].Open()
			if err == nil {
				seenMask, _ = io.ReadAll(f)
				f.Close()
			}
		}
		resp := map[string]any{
			"created": 1748428900,
			"data": []map[string]string{
				{"b64_json": base64.StdEncoding.EncodeToString(wantOut)},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	in := []byte("INPUT-1")
	mask := []byte("MASKBYTES")
	c := New(srv.URL, "up-key", 5*time.Second)
	got, err := c.Edit(context.Background(), EditRequest{
		Model:      "gpt-image-2",
		Prompt:     "edit me",
		N:          1,
		Size:       "1024x1024",
		Images:     [][]byte{in},
		ImageMimes: []string{"image/png"},
		Mask:       mask,
		MaskMime:   "image/png",
	})
	if err != nil {
		t.Fatalf("edit: %v", err)
	}
	if got.Created != 1748428900 || len(got.Images) != 1 || string(got.Images[0]) != string(wantOut) {
		t.Fatalf("unexpected: %+v", got)
	}
	if seenPrompt != "edit me" {
		t.Errorf("prompt = %q", seenPrompt)
	}
	if seenN != "1" {
		t.Errorf("n = %q", seenN)
	}
	if len(seenImages) != 1 || string(seenImages[0]) != string(in) {
		t.Errorf("image bytes mismatch: got %v", seenImages)
	}
	if string(seenMask) != string(mask) {
		t.Errorf("mask bytes mismatch: got %q", seenMask)
	}
}

func TestClient_Edit_4xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":"bad mask"}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k", time.Second)
	_, err := c.Edit(context.Background(), EditRequest{
		Prompt: "x", N: 1,
		Images:     [][]byte{[]byte("img")},
		ImageMimes: []string{"image/png"},
	})
	if !errors.Is(err, Err4xx) {
		t.Fatalf("err = %v want Err4xx", err)
	}
	var he *HTTPError
	if !errors.As(err, &he) || he.StatusCode != 422 {
		t.Fatalf("expected HTTPError 422, got %v", err)
	}
}
