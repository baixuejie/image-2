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

func FileHandler(repo fileFinder, store fileOpener) gin.HandlerFunc {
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
		rc, err := store.Open(f.LocalPath)
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to open file.", ""))
			return
		}
		defer rc.Close()
		c.DataFromReader(http.StatusOK, f.SizeBytes, f.MimeType, rc, nil)
	}
}
