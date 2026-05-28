package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestNew_RegistersAllCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	if m == nil {
		t.Fatal("New returned nil")
	}

	m.TasksCreated.WithLabelValues("test-key", "generation").Inc()
	m.TasksFinished.WithLabelValues("success").Inc()
	m.WorkerPoolSize.Set(32)

	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	Handler(reg).ServeHTTP(w, req)

	body := w.Body.String()
	for _, want := range []string{
		"image_tasks_created_total",
		"image_tasks_finished_total",
		"worker_pool_size",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}
