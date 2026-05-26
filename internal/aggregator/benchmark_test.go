package aggregator

import (
	"strconv"
	"testing"
	"time"
)

func BenchmarkAggregatorAddSingleQuery(b *testing.B) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newBenchmarkAggregator(b)
	event := CountedQuery{Query: "iphone 15", Timestamp: now, Weight: 1}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if err := agg.Add(event, now); err != nil {
			b.Fatalf("Add() error = %v", err)
		}
	}
}

func BenchmarkAggregatorAddManyQueries(b *testing.B) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newBenchmarkAggregator(b)
	queries := benchmarkQueries(10_000)

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		if err := agg.Add(CountedQuery{
			Query:     queries[i%len(queries)],
			Timestamp: now.Add(-time.Duration(i%300) * time.Second),
			Weight:    1,
		}, now); err != nil {
			b.Fatalf("Add() error = %v", err)
		}
	}
}

func BenchmarkSnapshotBuilderRebuild1K(b *testing.B) {
	benchmarkSnapshotBuilderRebuild(b, 1_000)
}

func BenchmarkSnapshotBuilderRebuild10K(b *testing.B) {
	benchmarkSnapshotBuilderRebuild(b, 10_000)
}

func benchmarkSnapshotBuilderRebuild(b *testing.B, queryCount int) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newBenchmarkAggregator(b)

	for i, query := range benchmarkQueries(queryCount) {
		if err := agg.Add(CountedQuery{
			Query:     query,
			Timestamp: now,
			Weight:    int64((i % 100) + 1),
		}, now); err != nil {
			b.Fatalf("Add() error = %v", err)
		}
	}

	builder := NewSnapshotBuilder(agg, SnapshotConfig{MaxItems: 1000})

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		builder.Rebuild(now, false, agg.WindowSize())
	}
}

func newBenchmarkAggregator(b *testing.B) *Aggregator {
	b.Helper()

	agg, err := New(DefaultConfig())
	if err != nil {
		b.Fatalf("New() error = %v", err)
	}

	return agg
}

func benchmarkQueries(count int) []string {
	queries := make([]string, count)
	for i := range queries {
		queries[i] = "query-" + strconv.Itoa(i)
	}

	return queries
}
