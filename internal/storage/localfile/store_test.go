package localfile

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/baixuejie/image-2/internal/task"
)

func TestStore_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	id := task.FileID("img_xyz")
	content := []byte("PNGDATA-binary-bytes")
	path, size, err := s.Save(context.Background(), id, "png", bytes.NewReader(content))
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if size != int64(len(content)) {
		t.Errorf("size = %d want %d", size, len(content))
	}
	if !strings.HasPrefix(path, dir) {
		t.Errorf("path %q must be under base %q", path, dir)
	}
	if !strings.HasSuffix(path, string(os.PathSeparator)+string(id)+".png") {
		t.Errorf("path %q must end with file_id.ext", path)
	}

	rc, err := s.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("content mismatch: %q", got)
	}
}

func TestStore_OpenRejectsTraversal(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)

	// Place a sibling file outside the base dir.
	outside := filepath.Join(filepath.Dir(dir), "outside.txt")
	if err := os.WriteFile(outside, []byte("nope"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	defer os.Remove(outside)

	traversal := filepath.Join(dir, "..", "outside.txt")
	if _, err := s.Open(traversal); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("err = %v want ErrInvalidPath", err)
	}
}

func TestStore_OpenRejectsAbsoluteOutside(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	if _, err := s.Open("/etc/passwd"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("err = %v want ErrInvalidPath", err)
	}
}

func TestStore_Remove(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	path := filepath.Join(dir, "img.png")
	if err := os.WriteFile(path, []byte("PNGDATA"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}

	if err := s.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat err = %v, want not exist", err)
	}
}

func TestStore_RemoveRejectsTraversal(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	outside := filepath.Join(filepath.Dir(dir), "outside.txt")
	if err := os.WriteFile(outside, []byte("nope"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	defer os.Remove(outside)

	traversal := filepath.Join(dir, "..", "outside.txt")
	if err := s.Remove(traversal); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("err = %v want ErrInvalidPath", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside file must remain: %v", err)
	}
}
