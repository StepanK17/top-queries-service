package httpserver

import (
	"net/http"
	"strconv"

	"github.com/StepanK17/top-queries-service/internal/aggregator"
)

const errorCodeInvalidLimit = "invalid_limit"

type TopProvider interface {
	Snapshot() aggregator.TopSnapshot
}

type TopLimitConfig struct {
	Default int
	Max     int
}

func handleTopQueries(provider TopProvider, limits TopLimitConfig) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		limit, ok := parseTopLimit(w, r, limits)
		if !ok {
			return
		}

		if provider == nil {
			writeJSON(w, http.StatusOK, aggregator.TopSnapshot{
				Items: []aggregator.TopItem{},
			})
			return
		}

		snapshot := provider.Snapshot()
		if snapshot.Items == nil {
			snapshot.Items = []aggregator.TopItem{}
		}
		if limit > len(snapshot.Items) {
			limit = len(snapshot.Items)
		}

		items := make([]aggregator.TopItem, limit)
		copy(items, snapshot.Items[:limit])
		snapshot.Items = items

		writeJSON(w, http.StatusOK, snapshot)
	}
}

func parseTopLimit(w http.ResponseWriter, r *http.Request, limits TopLimitConfig) (int, bool) {
	if limits.Default <= 0 {
		limits.Default = 10
	}
	if limits.Max <= 0 {
		limits.Max = 100
	}

	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return limits.Default, true
	}

	limit, err := strconv.Atoi(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, errorCodeInvalidLimit, "limit must be an integer")
		return 0, false
	}
	if limit < 1 || limit > limits.Max {
		writeError(w, http.StatusBadRequest, errorCodeInvalidLimit, "limit must be between 1 and "+strconv.Itoa(limits.Max))
		return 0, false
	}

	return limit, true
}
