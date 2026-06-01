package retention

import (
	"context"
	"time"

	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/task"
	"go.uber.org/zap"
)

type Settings interface {
	ImageRetentionDays(ctx context.Context) (int, error)
}

type Files interface {
	ListCreatedBefore(ctx context.Context, cutoff time.Time, limit int) ([]mysqlrepo.File, error)
	DeleteByID(ctx context.Context, id task.FileID) error
}

type Store interface {
	Remove(path string) error
}

type Cleaner struct {
	Settings Settings
	Files    Files
	Store    Store
	Logger   *zap.Logger
	Now      func() time.Time
	Limit    int
}

func (c *Cleaner) RunOnce(ctx context.Context) (int, error) {
	days, err := c.Settings.ImageRetentionDays(ctx)
	if err != nil {
		return 0, err
	}
	if days <= 0 {
		days = 3
	}
	now := time.Now().UTC()
	if c.Now != nil {
		now = c.Now().UTC()
	}
	limit := c.Limit
	if limit <= 0 {
		limit = 100
	}

	files, err := c.Files.ListCreatedBefore(ctx, now.Add(-time.Duration(days)*24*time.Hour), limit)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, file := range files {
		if err := c.Store.Remove(file.LocalPath); err != nil {
			if c.Logger != nil {
				c.Logger.Warn("remove expired image file", zap.String("file_id", string(file.FileID)), zap.String("path", file.LocalPath), zap.Error(err))
			}
			continue
		}
		if err := c.Files.DeleteByID(ctx, file.FileID); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

func (c *Cleaner) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Hour
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := c.RunOnce(ctx); err != nil && c.Logger != nil {
			c.Logger.Error("image retention cleanup", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
