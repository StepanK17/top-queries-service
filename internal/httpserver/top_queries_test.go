package httpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/aggregator"
)

type fakeTopProvider struct {
	snapshot aggregator.TopSnapshot
}

func (f fakeTopProvider) Snapshot() aggregator.TopSnapshot {
	return f.snapshot
}

func TestHandleTopQueriesDefaultLimit(t *testing.T) {
	handler := handleTopQueries(fakeTopProvider{snapshot: testSnapshot(3)}, TopLimitConfig{Default: 2, Max: 10})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/top-queries", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}

	var response aggregator.TopSnapshot
	decodeResponse(t, recorder, &response)

	if len(response.Items) != 2 {
		t.Fatalf("len(Items) = %d, want 2", len(response.Items))
	}
}

func TestHandleTopQueriesLimit(t *testing.T) {
	handler := handleTopQueries(fakeTopProvider{snapshot: testSnapshot(3)}, TopLimitConfig{Default: 10, Max: 10})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/top-queries?limit=1", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}

	var response aggregator.TopSnapshot
	decodeResponse(t, recorder, &response)

	if len(response.Items) != 1 {
		t.Fatalf("len(Items) = %d, want 1", len(response.Items))
	}
	if response.Items[0].Query != "query-1" {
		t.Fatalf("Items[0].Query = %q, want query-1", response.Items[0].Query)
	}
}

func TestHandleTopQueriesInvalidLimit(t *testing.T) {
	tests := []struct {
		name string
		path string
	}{
		{name: "not integer", path: "/v1/top-queries?limit=abc"},
		{name: "zero", path: "/v1/top-queries?limit=0"},
		{name: "negative", path: "/v1/top-queries?limit=-1"},
		{name: "too large", path: "/v1/top-queries?limit=101"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := handleTopQueries(fakeTopProvider{snapshot: testSnapshot(3)}, TopLimitConfig{Default: 10, Max: 100})

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, tt.path, nil))

			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
			}

			var response errorResponse
			decodeResponse(t, recorder, &response)
			if response.Error.Code != errorCodeInvalidLimit {
				t.Fatalf("error code = %q, want %q", response.Error.Code, errorCodeInvalidLimit)
			}
		})
	}
}

func TestHandleTopQueriesEmptySnapshotReturnsEmptyItems(t *testing.T) {
	handler := handleTopQueries(fakeTopProvider{
		snapshot: aggregator.TopSnapshot{
			WindowSeconds:       300,
			ActualWindowSeconds: 300,
			GeneratedAt:         time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC),
			Recovering:          false,
		},
	}, TopLimitConfig{Default: 10, Max: 100})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/top-queries", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}

	var raw map[string]json.RawMessage
	decodeResponse(t, recorder, &raw)

	items, ok := raw["items"]
	if !ok {
		t.Fatal("items field is missing")
	}
	if string(items) != "[]" {
		t.Fatalf("items = %s, want []", items)
	}
}

func TestHandleTopQueriesResponseFields(t *testing.T) {
	handler := handleTopQueries(fakeTopProvider{snapshot: testSnapshot(1)}, TopLimitConfig{Default: 10, Max: 100})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/top-queries", nil))

	var response aggregator.TopSnapshot
	decodeResponse(t, recorder, &response)

	if response.WindowSeconds != 300 {
		t.Fatalf("WindowSeconds = %d, want 300", response.WindowSeconds)
	}
	if response.ActualWindowSeconds != 120 {
		t.Fatalf("ActualWindowSeconds = %d, want 120", response.ActualWindowSeconds)
	}
	if !response.Recovering {
		t.Fatal("Recovering = false, want true")
	}
	if response.GeneratedAt.IsZero() {
		t.Fatal("GeneratedAt is zero")
	}
}

func testSnapshot(items int) aggregator.TopSnapshot {
	snapshot := aggregator.TopSnapshot{
		WindowSeconds:       300,
		ActualWindowSeconds: 120,
		GeneratedAt:         time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC),
		Recovering:          true,
		Items:               make([]aggregator.TopItem, 0, items),
	}

	for i := 1; i <= items; i++ {
		snapshot.Items = append(snapshot.Items, aggregator.TopItem{
			Query: "query-" + strconv.Itoa(i),
			Count: int64(100 - i),
		})
	}

	return snapshot
}

func decodeResponse(t *testing.T, recorder *httptest.ResponseRecorder, target any) {
	t.Helper()

	if err := json.Unmarshal(recorder.Body.Bytes(), target); err != nil {
		t.Fatalf("decode response: %v; body=%s", err, recorder.Body.String())
	}
}
