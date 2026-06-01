package retention

import (
	"context"
	"errors"
	"testing"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
)

func TestCleanerRunOnceRemovesExpiredFiles(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	files := &fakeFiles{
		files: []mysqlrepo.File{
			{FileID: "img_old", LocalPath: "/data/img_old.png", CreatedAt: now.Add(-4 * 24 * time.Hour)},
		},
	}
	store := &fakeStore{}
	cleaner := &Cleaner{
		Settings: fakeSettings{days: 3},
		Files:    files,
		Store:    store,
		Now:      func() time.Time { return now },
	}

	removed, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	if files.cutoff != now.Add(-3*24*time.Hour) {
		t.Fatalf("cutoff = %v", files.cutoff)
	}
	if store.removed[0] != "/data/img_old.png" {
		t.Fatalf("removed path = %q", store.removed[0])
	}
	if files.deleted[0] != task.FileID("img_old") {
		t.Fatalf("deleted id = %q", files.deleted[0])
	}
}

func TestCleanerKeepsDatabaseRecordWhenFileRemoveFails(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	files := &fakeFiles{files: []mysqlrepo.File{{FileID: "img_old", LocalPath: "/data/img_old.png", CreatedAt: now.Add(-4 * 24 * time.Hour)}}}
	cleaner := &Cleaner{
		Settings: fakeSettings{days: 3},
		Files:    files,
		Store:    &fakeStore{err: errors.New("remove failed")},
		Now:      func() time.Time { return now },
	}

	removed, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if removed != 0 {
		t.Fatalf("removed = %d, want 0", removed)
	}
	if len(files.deleted) != 0 {
		t.Fatalf("database record must remain when file remove fails: %v", files.deleted)
	}
}

type fakeSettings struct {
	days int
}

func (f fakeSettings) ImageRetentionDays(context.Context) (int, error) {
	return f.days, nil
}

type fakeFiles struct {
	files   []mysqlrepo.File
	cutoff  time.Time
	deleted []task.FileID
}

func (f *fakeFiles) ListCreatedBefore(_ context.Context, cutoff time.Time, _ int) ([]mysqlrepo.File, error) {
	f.cutoff = cutoff
	return f.files, nil
}

func (f *fakeFiles) DeleteByID(_ context.Context, id task.FileID) error {
	f.deleted = append(f.deleted, id)
	return nil
}

type fakeStore struct {
	removed []string
	err     error
}

func (f *fakeStore) Remove(path string) error {
	f.removed = append(f.removed, path)
	return f.err
}
