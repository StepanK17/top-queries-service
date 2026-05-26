package aggregator

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestSnapshotBuilderRebuildSortsAndLimits(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "lego", Timestamp: now, Weight: 3}, now)
	mustAdd(t, agg, CountedQuery{Query: "iphone", Timestamp: now, Weight: 10}, now)
	mustAdd(t, agg, CountedQuery{Query: "airpods", Timestamp: now, Weight: 5}, now)

	builder := NewSnapshotBuilder(agg, SnapshotConfig{MaxItems: 2})
	snapshot := builder.Rebuild(now, false, agg.WindowSize())

	if snapshot.WindowSeconds != 5 {
		t.Fatalf("WindowSeconds = %d, want 5", snapshot.WindowSeconds)
	}
	if snapshot.ActualWindowSeconds != 5 {
		t.Fatalf("ActualWindowSeconds = %d, want 5", snapshot.ActualWindowSeconds)
	}
	if snapshot.Recovering {
		t.Fatal("Recovering = true")
	}
	if !snapshot.GeneratedAt.Equal(now) {
		t.Fatalf("GeneratedAt = %s, want %s", snapshot.GeneratedAt, now)
	}
	if len(snapshot.Items) != 2 {
		t.Fatalf("len(Items) = %d, want 2", len(snapshot.Items))
	}
	if snapshot.Items[0] != (TopItem{Query: "iphone", Count: 10}) {
		t.Fatalf("Items[0] = %+v", snapshot.Items[0])
	}
	if snapshot.Items[1] != (TopItem{Query: "airpods", Count: 5}) {
		t.Fatalf("Items[1] = %+v", snapshot.Items[1])
	}
}

func TestSnapshotBuilderTieBreaksByQuery(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "z query", Timestamp: now, Weight: 1}, now)
	mustAdd(t, agg, CountedQuery{Query: "a query", Timestamp: now, Weight: 1}, now)

	builder := NewSnapshotBuilder(agg, SnapshotConfig{MaxItems: 10})
	snapshot := builder.Rebuild(now, false, agg.WindowSize())

	if snapshot.Items[0].Query != "a query" {
		t.Fatalf("first query = %q, want a query", snapshot.Items[0].Query)
	}
}

func TestSnapshotBuilderAppliesPolicyBeforeLimit(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "blocked", Timestamp: now, Weight: 100}, now)
	mustAdd(t, agg, CountedQuery{Query: "allowed", Timestamp: now, Weight: 1}, now)

	builder := NewSnapshotBuilder(agg, SnapshotConfig{
		MaxItems: 1,
		QueryPolicy: func(query string) bool {
			return query != "blocked"
		},
	})
	snapshot := builder.Rebuild(now, false, agg.WindowSize())

	if len(snapshot.Items) != 1 {
		t.Fatalf("len(Items) = %d, want 1", len(snapshot.Items))
	}
	if snapshot.Items[0].Query != "allowed" {
		t.Fatalf("Items[0].Query = %q, want allowed", snapshot.Items[0].Query)
	}
}

func TestSnapshotBuilderTopReturnsCopy(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "iphone", Timestamp: now, Weight: 10}, now)

	builder := NewSnapshotBuilder(agg, SnapshotConfig{MaxItems: 10})
	builder.Rebuild(now, false, agg.WindowSize())

	top := builder.Top(1)
	top[0].Count = 999

	again := builder.Top(1)
	if again[0].Count != 10 {
		t.Fatalf("snapshot was mutated through Top result, count = %d", again[0].Count)
	}
}

func TestSnapshotBuilderStoreCopiesItems(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	builder := NewSnapshotBuilder(agg, SnapshotConfig{MaxItems: 10})

	items := []TopItem{{Query: "iphone", Count: 10}}
	builder.Store(TopSnapshot{
		WindowSeconds:       300,
		ActualWindowSeconds: 300,
		GeneratedAt:         now,
		Recovering:          true,
		Items:               items,
	})
	items[0].Count = 999

	snapshot := builder.Snapshot()
	if snapshot.Items[0].Count != 10 {
		t.Fatalf("snapshot was mutated through original items slice, count = %d", snapshot.Items[0].Count)
	}
	if !snapshot.Recovering {
		t.Fatal("Recovering = false, want true")
	}
}

func TestSnapshotBuilderRun(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	mustAdd(t, agg, CountedQuery{Query: "iphone", Timestamp: now, Weight: 1}, now)

	builder := NewSnapshotBuilder(agg, SnapshotConfig{
		MaxItems:        10,
		RebuildInterval: time.Millisecond,
	})

	var mu sync.Mutex
	current := now
	nowFunc := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return current
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go builder.Run(
		ctx,
		nowFunc,
		func() bool { return true },
		func() time.Duration { return 2 * time.Second },
	)

	deadline := time.After(200 * time.Millisecond)
	for {
		snapshot := builder.Snapshot()
		if len(snapshot.Items) == 1 && snapshot.Recovering && snapshot.ActualWindowSeconds == 2 {
			return
		}

		select {
		case <-deadline:
			t.Fatalf("snapshot was not rebuilt, snapshot=%+v", snapshot)
		default:
			time.Sleep(time.Millisecond)
		}
	}
}
