package httpserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/aggregator"
)

func BenchmarkHandleTopQueriesLimit10From1KSnapshot(b *testing.B) {
	benchmarkHandleTopQueries(b, 1_000, 10)
}

func BenchmarkHandleTopQueriesLimit100From1KSnapshot(b *testing.B) {
	benchmarkHandleTopQueries(b, 1_000, 100)
}

func benchmarkHandleTopQueries(b *testing.B, snapshotItems, limit int) {
	handler := handleTopQueries(
		fakeTopProvider{snapshot: benchmarkSnapshot(snapshotItems)},
		TopLimitConfig{Default: 10, Max: 100},
	)
	request := httptest.NewRequest(http.MethodGet, "/v1/top-queries?limit="+strconv.Itoa(limit), nil)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			b.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
		}
		_, _ = io.Copy(io.Discard, recorder.Body)
	}
}

func benchmarkSnapshot(items int) aggregator.TopSnapshot {
	snapshot := aggregator.TopSnapshot{
		WindowSeconds:       300,
		ActualWindowSeconds: 300,
		GeneratedAt:         time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC),
		Items:               make([]aggregator.TopItem, items),
	}

	for i := range snapshot.Items {
		snapshot.Items[i] = aggregator.TopItem{
			Query: "query-" + strconv.Itoa(i),
			Count: int64(items - i),
		}
	}

	return snapshot
}
