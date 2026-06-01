package runtime

import (
	"context"

	"github.com/baixuejie/image-2/internal/admin"
)

type AdminSettingsAdapter struct {
	manager *SettingsManager
}

func NewAdminSettingsAdapter(manager *SettingsManager) *AdminSettingsAdapter {
	return &AdminSettingsAdapter{manager: manager}
}

func (a *AdminSettingsAdapter) Snapshot(ctx context.Context) (admin.SettingsSnapshot, error) {
	snap, err := a.manager.Snapshot(ctx)
	if err != nil {
		return admin.SettingsSnapshot{}, err
	}
	return admin.SettingsSnapshot{
		UpstreamBaseURL:          snap.UpstreamBaseURL,
		UpstreamConcurrencyLimit: snap.UpstreamConcurrencyLimit,
		ImageRetentionDays:       snap.ImageRetentionDays,
	}, nil
}

func (a *AdminSettingsAdapter) Update(ctx context.Context, update admin.SettingsUpdate) (admin.SettingsSnapshot, error) {
	if err := a.manager.Update(ctx, Update{
		UpstreamBaseURL:          update.UpstreamBaseURL,
		UpstreamConcurrencyLimit: update.UpstreamConcurrencyLimit,
		ImageRetentionDays:       update.ImageRetentionDays,
	}); err != nil {
		return admin.SettingsSnapshot{}, err
	}
	return a.Snapshot(ctx)
}
