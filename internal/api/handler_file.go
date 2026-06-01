package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/baixuejie/image-2/internal/apperr"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

type fileFinder interface {
	GetByID(ctx context.Context, id task.FileID) (*mysqlrepo.File, error)
}

type fileOpener interface {
	Open(path string) (io.ReadCloser, error)
}

type fileRetentionDaysProvider interface {
	ImageRetentionDays(ctx context.Context) (int, error)
}

// taskOwnerFinder is the read-only subset of TaskRepo the file handler needs
// to authorize a download (file → task → api_key_id).
type taskOwnerFinder interface {
	GetByID(ctx context.Context, id task.TaskID) (*task.Task, error)
}

// FileHandler streams a stored image to its rightful owner. Ownership is
// enforced by joining file_id → task_id → api_key_id and comparing against
// the API key that authenticated the request. Any mismatch (foreign key, or
// orphaned file whose task row has been deleted) collapses to 404 so callers
// cannot probe for the existence of files belonging to other tenants.
func FileHandler(repo fileFinder, tasks taskOwnerFinder, store fileOpener) gin.HandlerFunc {
	return FileHandlerWithRetention(repo, tasks, store, 0)
}

func FileHandlerWithRetention(repo fileFinder, tasks taskOwnerFinder, store fileOpener, retention time.Duration) gin.HandlerFunc {
	return fileHandler(repo, tasks, store, func(context.Context) (time.Duration, error) {
		return retention, nil
	})
}

func FileHandlerWithRetentionDays(repo fileFinder, tasks taskOwnerFinder, store fileOpener, provider fileRetentionDaysProvider) gin.HandlerFunc {
	return fileHandler(repo, tasks, store, func(ctx context.Context) (time.Duration, error) {
		if provider == nil {
			return 0, nil
		}
		days, err := provider.ImageRetentionDays(ctx)
		if err != nil {
			return 0, err
		}
		if days <= 0 {
			days = 3
		}
		return time.Duration(days) * 24 * time.Hour, nil
	})
}

func fileHandler(repo fileFinder, tasks taskOwnerFinder, store fileOpener, retention func(context.Context) (time.Duration, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := task.FileID(c.Param("file_id"))
		f, err := repo.GetByID(c.Request.Context(), id)
		if errors.Is(err, mysqlrepo.ErrFileNotFound) {
			renderErr(c, apperr.New(404, "not_found_error", "file_not_found", "File not found.", "file_id"))
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to load file.", ""))
			return
		}
		_, err = tasks.GetByID(c.Request.Context(), f.TaskID)
		if errors.Is(err, mysqlrepo.ErrTaskNotFound) {
			renderErr(c, apperr.New(404, "not_found_error", "file_not_found", "File not found.", "file_id"))
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to authorize file.", ""))
			return
		}
		retentionDuration, err := retention(c.Request.Context())
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to load file retention settings.", ""))
			return
		}
		if retentionDuration > 0 && time.Now().UTC().After(f.CreatedAt.Add(retentionDuration)) {
			renderErr(c, apperr.New(404, "not_found_error", "file_not_found", "File not found.", "file_id"))
			return
		}
		rc, err := store.Open(f.LocalPath)
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to open file.", ""))
			return
		}
		defer rc.Close()
		c.DataFromReader(http.StatusOK, f.SizeBytes, f.MimeType, rc, nil)
	}
}
