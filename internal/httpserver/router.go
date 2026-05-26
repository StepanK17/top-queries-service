package httpserver

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/StepanK17/top-queries-service/internal/policy"
)

const defaultReadHeaderTimeout = 5 * time.Second
const defaultStopListMaxBodyBytes = 1 << 20

type Router struct {
	logger           *slog.Logger
	ready            ReadyProvider
	topProvider      TopProvider
	topLimits        TopLimitConfig
	stopList         *policy.StopList
	onStopListChange func()
	metrics          MetricsProvider
	httpMetrics      HTTPMetrics
	maxBodyBytes     int64
}

func NewRouter(logger *slog.Logger, ready ReadyProvider, topProvider TopProvider, topLimits TopLimitConfig, stopList *policy.StopList, onStopListChange func(), metrics MetricsProvider, httpMetrics HTTPMetrics, maxBodyBytes int64) *Router {
	if logger == nil {
		logger = slog.Default()
	}
	if onStopListChange == nil {
		onStopListChange = func() {}
	}
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultStopListMaxBodyBytes
	}

	return &Router{
		logger:           logger,
		ready:            ready,
		topProvider:      topProvider,
		topLimits:        topLimits,
		stopList:         stopList,
		onStopListChange: onStopListChange,
		metrics:          metrics,
		httpMetrics:      httpMetrics,
		maxBodyBytes:     maxBodyBytes,
	}
}

func (r *Router) Handler() http.Handler {
	mux := http.NewServeMux()
	r.handle(mux, "GET /healthz", http.HandlerFunc(handleHealthz))
	r.handle(mux, "GET /readyz", handleReadyz(r.ready))
	r.handle(mux, "GET /metrics", handleMetrics(r.metrics))
	r.handle(mux, "GET /v1/top-queries", handleTopQueries(r.topProvider, r.topLimits))
	r.handle(mux, "GET /v1/stop-list", handleListStopList(r.stopList))
	r.handle(mux, "POST /v1/stop-list", handleAddStopListRule(r.stopList, r.onStopListChange, r.maxBodyBytes))
	r.handle(mux, "DELETE /v1/stop-list/{id}", handleDeleteStopListRule(r.stopList, r.onStopListChange))

	return mux
}

func (r *Router) handle(mux *http.ServeMux, pattern string, handler http.Handler) {
	mux.Handle(pattern, loggingMiddleware(r.logger, r.httpMetrics, routeLabel(pattern), handler))
}

func routeLabel(pattern string) string {
	for i, ch := range pattern {
		if ch == ' ' || ch == '\t' {
			return pattern[i+1:]
		}
	}
	return pattern
}
