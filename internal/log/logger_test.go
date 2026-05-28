package log

import (
	"strings"
	"testing"
)

func TestNew_LevelInfo(t *testing.T) {
	logger, err := New("info")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if logger == nil {
		t.Fatal("logger is nil")
	}
}

func TestNew_RejectsInvalidLevel(t *testing.T) {
	_, err := New("nope")
	if err == nil || !strings.Contains(err.Error(), "invalid log level") {
		t.Fatalf("expected invalid log level error, got %v", err)
	}
}
