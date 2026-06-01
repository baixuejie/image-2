package localfile

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/baixuejie/image-2/internal/task"
)

var ErrInvalidPath = errors.New("localfile: path escapes base directory")

type Store struct {
	baseDir string
	now     func() time.Time
}

func New(baseDir string) *Store {
	return &Store{baseDir: baseDir, now: func() time.Time { return time.Now().UTC() }}
}

func (s *Store) Save(ctx context.Context, fileID task.FileID, ext string, content io.Reader) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	t := s.now()
	dir := filepath.Join(s.baseDir,
		fmt.Sprintf("%04d", t.Year()),
		fmt.Sprintf("%02d", int(t.Month())),
		fmt.Sprintf("%02d", t.Day()),
	)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", 0, fmt.Errorf("mkdir: %w", err)
	}
	path := filepath.Join(dir, string(fileID)+"."+strings.TrimPrefix(ext, "."))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", 0, fmt.Errorf("open: %w", err)
	}
	defer f.Close()
	n, err := io.Copy(f, content)
	if err != nil {
		return "", 0, fmt.Errorf("write: %w", err)
	}
	return path, n, nil
}

func (s *Store) Open(path string) (io.ReadCloser, error) {
	cleaned := filepath.Clean(path)
	base := filepath.Clean(s.baseDir)
	rel, err := filepath.Rel(base, cleaned)
	if err != nil {
		return nil, ErrInvalidPath
	}
	if rel == "." || strings.HasPrefix(rel, "..") || strings.Contains(rel, ".."+string(os.PathSeparator)) {
		return nil, ErrInvalidPath
	}
	if filepath.IsAbs(rel) {
		return nil, ErrInvalidPath
	}
	f, err := os.Open(cleaned)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (s *Store) Remove(path string) error {
	cleaned := filepath.Clean(path)
	base := filepath.Clean(s.baseDir)
	rel, err := filepath.Rel(base, cleaned)
	if err != nil {
		return ErrInvalidPath
	}
	if rel == "." || strings.HasPrefix(rel, "..") || strings.Contains(rel, ".."+string(os.PathSeparator)) {
		return ErrInvalidPath
	}
	if filepath.IsAbs(rel) {
		return ErrInvalidPath
	}
	if err := os.Remove(cleaned); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
