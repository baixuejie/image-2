package task

import (
	"strings"
	"testing"
	"time"
)

func TestNewTaskID_Format(t *testing.T) {
	id := NewTaskID()
	if !strings.HasPrefix(string(id), "img_") {
		t.Fatalf("missing prefix: %s", id)
	}
	if len(id) != 4+26 {
		t.Fatalf("len = %d (want 30): %s", len(id), id)
	}
}

func TestNewTaskID_Unique(t *testing.T) {
	seen := make(map[TaskID]struct{}, 1000)
	for i := 0; i < 1000; i++ {
		id := NewTaskID()
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate: %s", id)
		}
		seen[id] = struct{}{}
	}
}

func TestStatus_Valid(t *testing.T) {
	for _, s := range []Status{StatusPending, StatusRunning, StatusSuccess, StatusFailed} {
		if !s.Valid() {
			t.Errorf("%q should be valid", s)
		}
	}
	if Status("nope").Valid() {
		t.Error(`"nope" should be invalid`)
	}
}

func TestTask_IsTerminal(t *testing.T) {
	cases := map[Status]bool{
		StatusPending: false, StatusRunning: false,
		StatusSuccess: true, StatusFailed: true,
	}
	for s, want := range cases {
		if got := (&Task{Status: s}).IsTerminal(); got != want {
			t.Errorf("status=%q got=%v want=%v", s, got, want)
		}
	}
	_ = time.Now
}
