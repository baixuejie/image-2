package api

import (
	"context"
	"errors"
	"io"
	"net/http"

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
	return func(c *gin.Context) {
		k, ok := APIKeyFromContext(c)
		if !ok {
			renderErr(c, apperr.New(401, "authentication_error", "invalid_api_key", "Invalid or missing API key.", ""))
			return
		}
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
		t, err := tasks.GetByID(c.Request.Context(), f.TaskID)
		if errors.Is(err, mysqlrepo.ErrTaskNotFound) {
			renderErr(c, apperr.New(404, "not_found_error", "file_not_found", "File not found.", "file_id"))
			return
		}
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to authorize file.", ""))
			return
		}
		if t.APIKeyID != k.ID {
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
