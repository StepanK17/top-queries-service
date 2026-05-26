package redissnapshot

import (
	"context"
	"time"

	"github.com/StepanK17/top-queries-service/internal/aggregator"
)

type SnapshotProvider interface {
	Snapshot() aggregator.TopSnapshot
}

func RunPublisher(ctx context.Context, store *Store, provider SnapshotProvider, interval time.Duration, onError func(error)) {
	if store == nil || provider == nil {
		return
	}
	if interval <= 0 {
		interval = time.Second
	}
	if onError == nil {
		onError = func(error) {}
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := store.Save(ctx, provider.Snapshot()); err != nil {
				onError(err)
			}
		}
	}
}
