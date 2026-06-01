package runtime

import "testing"

func TestSettingsSnapshotAppliesOverrides(t *testing.T) {
	store := NewMemoryStore(map[string]string{
		KeyUpstreamBaseURL:          "https://runtime.example.com",
		KeyUpstreamConcurrencyLimit: "7",
		KeyImageRetentionDays:       "9",
	})
	manager := NewSettingsManager(Defaults{
		UpstreamBaseURL:          "https://default.example.com",
		UpstreamConcurrencyLimit: 3,
		ImageRetentionDays:       3,
	}, store)

	got, err := manager.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if got.UpstreamBaseURL != "https://runtime.example.com" {
		t.Fatalf("base url = %q", got.UpstreamBaseURL)
	}
	if got.UpstreamConcurrencyLimit != 7 {
		t.Fatalf("limit = %d", got.UpstreamConcurrencyLimit)
	}
	if got.ImageRetentionDays != 9 {
		t.Fatalf("retention days = %d", got.ImageRetentionDays)
	}
}

func TestSettingsDefaultImageRetentionDays(t *testing.T) {
	manager := NewSettingsManager(Defaults{
		UpstreamBaseURL:          "https://default.example.com",
		UpstreamConcurrencyLimit: 1,
	}, NewMemoryStore(nil))

	got, err := manager.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if got.ImageRetentionDays != 3 {
		t.Fatalf("retention days = %d, want 3", got.ImageRetentionDays)
	}
}

func TestSettingsUpdateRejectsInvalidConcurrency(t *testing.T) {
	manager := NewSettingsManager(Defaults{UpstreamBaseURL: "https://default.example.com", UpstreamConcurrencyLimit: 1}, NewMemoryStore(nil))

	if err := manager.Update(t.Context(), Update{UpstreamBaseURL: "https://ok.example.com", UpstreamConcurrencyLimit: 0}); err == nil {
		t.Fatal("expected invalid concurrency error")
	}
}

func TestSettingsUpdateRejectsInvalidRetentionDays(t *testing.T) {
	manager := NewSettingsManager(Defaults{UpstreamBaseURL: "https://default.example.com", UpstreamConcurrencyLimit: 1}, NewMemoryStore(nil))

	if err := manager.Update(t.Context(), Update{
		UpstreamBaseURL:          "https://ok.example.com",
		UpstreamConcurrencyLimit: 1,
		ImageRetentionDays:       0,
	}); err == nil {
		t.Fatal("expected invalid retention days error")
	}
}
