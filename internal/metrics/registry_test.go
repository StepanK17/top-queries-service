package metrics

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/processor"
)

func TestRegistryHandlerExposesMetrics(t *testing.T) {
	registry := NewRegistry()
	registry.ObserveHTTPRequest("GET", "/v1/top-queries", 200, 10*time.Millisecond)
	registry.ObserveHTTPRequest("GET", "/v1/top-queries", 200, 20*time.Millisecond)
	registry.ObserveKafkaResult(processor.Result{Accepted: true, Reason: processor.ReasonProcessed})
	registry.ObserveKafkaResult(processor.Result{Dropped: true, Reason: processor.ReasonStopList})
	registry.ObserveKafkaCommit()
	registry.ObserveKafkaFetchError()
	registry.ObserveKafkaCommitError()
	registry.SetRecovering(true)
	registry.ObserveRecovery(100*time.Millisecond, 2, 1, 0)
	registry.ObserveSnapshotRebuild(time.Millisecond, 5)
	registry.ObserveRedisSnapshotSaveError()
	registry.ObserveRedisSnapshotLoadError()

	body := scrape(t, registry)
	wantParts := []string{
		`# TYPE top_queries_http_requests_total counter`,
		`top_queries_http_requests_total{method="GET",path="/v1/top-queries",status="200"} 2`,
		`top_queries_http_request_duration_seconds_count{method="GET",path="/v1/top-queries",status="200"} 2`,
		`top_queries_kafka_messages_total{reason="processed",result="accepted"} 1`,
		`top_queries_kafka_messages_total{reason="stop_list",result="dropped"} 1`,
		`top_queries_kafka_commits_total 1`,
		`top_queries_kafka_fetch_errors_total 1`,
		`top_queries_kafka_commit_errors_total 1`,
		`top_queries_recovering 1`,
		`top_queries_recovery_messages_total{result="accepted"} 2`,
		`top_queries_recovery_messages_total{result="dropped"} 1`,
		`top_queries_recovery_duration_seconds_count 1`,
		`top_queries_snapshot_rebuild_duration_seconds_count 1`,
		`top_queries_snapshot_items 5`,
		`top_queries_redis_snapshot_save_errors_total 1`,
		`top_queries_redis_snapshot_load_errors_total 1`,
	}
	for _, want := range wantParts {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output does not contain %q\nbody:\n%s", want, body)
		}
	}
}

func TestRegistryEscapesLabels(t *testing.T) {
	registry := NewRegistry()
	registry.ObserveHTTPRequest("GET", `/bad"path`, 500, time.Millisecond)

	body := scrape(t, registry)
	if !strings.Contains(body, `path="/bad\"path"`) {
		t.Fatalf("metrics output did not escape label:\n%s", body)
	}
}

func TestRegistryConcurrentObserve(t *testing.T) {
	registry := NewRegistry()

	const workers = 16
	const perWorker = 100

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for range perWorker {
				registry.ObserveHTTPRequest("GET", "/healthz", 200, time.Millisecond)
				registry.ObserveKafkaResult(processor.Result{Accepted: true, Reason: processor.ReasonProcessed})
				registry.ObserveKafkaCommit()
			}
		}()
	}
	wg.Wait()

	body := scrape(t, registry)
	want := workers * perWorker
	if !strings.Contains(body, `top_queries_http_requests_total{method="GET",path="/healthz",status="200"} `+strconv.Itoa(want)) {
		t.Fatalf("http counter mismatch:\n%s", body)
	}
	if !strings.Contains(body, `top_queries_kafka_messages_total{reason="processed",result="accepted"} `+strconv.Itoa(want)) {
		t.Fatalf("kafka counter mismatch:\n%s", body)
	}
	if !strings.Contains(body, `top_queries_kafka_commits_total `+strconv.Itoa(want)) {
		t.Fatalf("commit counter mismatch:\n%s", body)
	}
}

func scrape(t *testing.T, registry *Registry) string {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	registry.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	return rec.Body.String()
}
