package httpserver

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/metrics"
	"github.com/StepanK17/top-queries-service/internal/policy"
)

func TestRouterUsesRoutePatternForHTTPMetrics(t *testing.T) {
	registry := metrics.NewRegistry()
	stopList := policy.NewStopList()
	if err := stopList.Add(policy.StopListRule{ID: "dynamic-id", Term: "казино", MatchType: policy.MatchToken}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	router := NewRouter(
		slog.Default(),
		NewReadiness(),
		nil,
		TopLimitConfig{Default: 10, Max: 100},
		stopList,
		nil,
		registry,
		registry,
		defaultStopListMaxBodyBytes,
	)

	request := httptest.NewRequest(http.MethodDelete, "/v1/stop-list/dynamic-id", nil)
	recorder := httptest.NewRecorder()
	router.Handler().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}

	metricsRecorder := httptest.NewRecorder()
	registry.Handler().ServeHTTP(metricsRecorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := metricsRecorder.Body.String()
	if !strings.Contains(body, `path="/v1/stop-list/{id}"`) {
		t.Fatalf("metrics do not contain route pattern label:\n%s", body)
	}
	if strings.Contains(body, `dynamic-id`) {
		t.Fatalf("metrics contain raw path value:\n%s", body)
	}
}

func TestServerAppliesTimeoutConfig(t *testing.T) {
	readiness := NewReadiness()
	server := New(":0", http.NewServeMux(), readiness, slog.Default(), Config{
		ReadTimeout:       time.Second,
		ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout:      3 * time.Second,
		IdleTimeout:       4 * time.Second,
	})

	if server.httpServer.ReadTimeout != time.Second {
		t.Fatalf("ReadTimeout = %s, want 1s", server.httpServer.ReadTimeout)
	}
	if server.httpServer.ReadHeaderTimeout != 2*time.Second {
		t.Fatalf("ReadHeaderTimeout = %s, want 2s", server.httpServer.ReadHeaderTimeout)
	}
	if server.httpServer.WriteTimeout != 3*time.Second {
		t.Fatalf("WriteTimeout = %s, want 3s", server.httpServer.WriteTimeout)
	}
	if server.httpServer.IdleTimeout != 4*time.Second {
		t.Fatalf("IdleTimeout = %s, want 4s", server.httpServer.IdleTimeout)
	}
}
