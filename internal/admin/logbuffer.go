package admin

import (
	"bytes"
	"strings"
	"sync"
	"time"
)

type LogEntry struct {
	Time    time.Time `json:"time"`
	Line    string    `json:"line"`
	Level   string    `json:"level,omitempty"`
	Message string    `json:"message,omitempty"`
}

type LogBuffer struct {
	mu      sync.RWMutex
	max     int
	entries []LogEntry
}

func NewLogBuffer(max int) *LogBuffer {
	if max <= 0 {
		max = 500
	}
	return &LogBuffer{max: max}
}

func (b *LogBuffer) Write(p []byte) (int, error) {
	lines := bytes.Split(bytes.TrimRight(p, "\n"), []byte("\n"))
	now := time.Now().UTC()

	b.mu.Lock()
	defer b.mu.Unlock()
	for _, raw := range lines {
		line := strings.TrimSpace(string(raw))
		if line == "" {
			continue
		}
		b.entries = append(b.entries, LogEntry{Time: now, Line: line})
		if len(b.entries) > b.max {
			b.entries = b.entries[len(b.entries)-b.max:]
		}
	}
	return len(p), nil
}

func (b *LogBuffer) List(level, query string, limit int) []LogEntry {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if limit <= 0 || limit > b.max {
		limit = b.max
	}
	level = strings.ToLower(strings.TrimSpace(level))
	query = strings.ToLower(strings.TrimSpace(query))

	out := make([]LogEntry, 0, min(limit, len(b.entries)))
	for i := len(b.entries) - 1; i >= 0 && len(out) < limit; i-- {
		ent := b.entries[i]
		line := strings.ToLower(ent.Line)
		if level != "" && !strings.Contains(line, `"level":"`+level+`"`) {
			continue
		}
		if query != "" && !strings.Contains(line, query) {
			continue
		}
		out = append(out, ent)
	}
	return out
}
