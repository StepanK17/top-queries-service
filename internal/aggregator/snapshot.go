package aggregator

import (
	"context"
	"sort"
	"sync/atomic"
	"time"
)

type QueryPolicyFunc func(query string) bool

type SnapshotConfig struct {
	MaxItems        int
	RebuildInterval time.Duration
	QueryPolicy     QueryPolicyFunc
	Metrics         SnapshotMetrics
}

type SnapshotMetrics interface {
	ObserveSnapshotRebuild(duration time.Duration, items int)
}

func DefaultSnapshotConfig() SnapshotConfig {
	return SnapshotConfig{
		MaxItems:        1000,
		RebuildInterval: time.Second,
	}
}

type TopItem struct {
	Query string `json:"query"`
	Count int64  `json:"count"`
}

type TopSnapshot struct {
	WindowSeconds       int64     `json:"window_seconds"`
	ActualWindowSeconds int64     `json:"actual_window_seconds"`
	GeneratedAt         time.Time `json:"generated_at"`
	Recovering          bool      `json:"recovering"`
	Items               []TopItem `json:"items"`
}

type SnapshotBuilder struct {
	aggregator *Aggregator
	maxItems   int
	interval   time.Duration
	policy     QueryPolicyFunc
	metrics    SnapshotMetrics
	snapshot   atomic.Value
}

func NewSnapshotBuilder(aggregator *Aggregator, cfg SnapshotConfig) *SnapshotBuilder {
	if cfg.MaxItems <= 0 {
		cfg.MaxItems = DefaultSnapshotConfig().MaxItems
	}
	if cfg.RebuildInterval <= 0 {
		cfg.RebuildInterval = DefaultSnapshotConfig().RebuildInterval
	}
	if cfg.QueryPolicy == nil {
		cfg.QueryPolicy = func(string) bool { return true }
	}

	builder := &SnapshotBuilder{
		aggregator: aggregator,
		maxItems:   cfg.MaxItems,
		interval:   cfg.RebuildInterval,
		policy:     cfg.QueryPolicy,
		metrics:    cfg.Metrics,
	}
	builder.snapshot.Store(TopSnapshot{})

	return builder
}

func (b *SnapshotBuilder) Rebuild(now time.Time, recovering bool, actualWindow time.Duration) TopSnapshot {
	start := time.Now()
	totals := b.aggregator.Totals(now)
	items := make([]TopItem, 0, min(len(totals), b.maxItems))
	for query, count := range totals {
		if count <= 0 || !b.policy(query) {
			continue
		}
		items = append(items, TopItem{Query: query, Count: count})
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].Count == items[j].Count {
			return items[i].Query < items[j].Query
		}
		return items[i].Count > items[j].Count
	})

	if len(items) > b.maxItems {
		items = items[:b.maxItems]
	}

	items = append([]TopItem(nil), items...)
	snapshot := TopSnapshot{
		WindowSeconds:       int64(b.aggregator.WindowSize().Seconds()),
		ActualWindowSeconds: int64(actualWindow.Seconds()),
		GeneratedAt:         now.UTC(),
		Recovering:          recovering,
		Items:               items,
	}
	b.snapshot.Store(snapshot)
	if b.metrics != nil {
		b.metrics.ObserveSnapshotRebuild(time.Since(start), len(items))
	}

	return snapshot
}

func (b *SnapshotBuilder) Snapshot() TopSnapshot {
	snapshot, _ := b.snapshot.Load().(TopSnapshot)
	return snapshot
}

func (b *SnapshotBuilder) Store(snapshot TopSnapshot) {
	if snapshot.Items == nil {
		snapshot.Items = []TopItem{}
	}
	snapshot.Items = append([]TopItem(nil), snapshot.Items...)
	b.snapshot.Store(snapshot)
}

func (b *SnapshotBuilder) Top(limit int) []TopItem {
	if limit <= 0 {
		return nil
	}

	snapshot := b.Snapshot()
	if limit > len(snapshot.Items) {
		limit = len(snapshot.Items)
	}

	result := make([]TopItem, limit)
	copy(result, snapshot.Items[:limit])

	return result
}

func (b *SnapshotBuilder) Run(ctx context.Context, now func() time.Time, recovering func() bool, actualWindow func() time.Duration) {
	if now == nil {
		now = time.Now
	}
	if recovering == nil {
		recovering = func() bool { return false }
	}
	if actualWindow == nil {
		actualWindow = b.aggregator.WindowSize
	}

	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.Rebuild(now(), recovering(), actualWindow())
		}
	}
}
