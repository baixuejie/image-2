package upstream

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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
