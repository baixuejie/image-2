package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

func TestHealthz(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	h := NewServer(Deps{Registry: reg, Metrics: m})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), `"ok":true`) {
		t.Errorf("body = %q", w.Body.String())
	}
}

func TestMetricsExposed(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	h := NewServer(Deps{Registry: reg, Metrics: m})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "go_goroutines") {
		t.Errorf("metrics body missing go_goroutines: %s", w.Body.String())
	}
}
