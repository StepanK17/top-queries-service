package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/StepanK17/top-queries-service/internal/processor"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	kafkaResultAccepted  = "accepted"
	kafkaResultDropped   = "dropped"
	kafkaResultRetryable = "retryable"
	kafkaResultUnknown   = "unknown"
)

type Registry struct {
	registry *prometheus.Registry

	httpRequests        *prometheus.CounterVec
	httpRequestDuration *prometheus.HistogramVec

	kafkaMessages     *prometheus.CounterVec
	kafkaCommits      prometheus.Counter
	kafkaFetchErrors  prometheus.Counter
	kafkaCommitErrors prometheus.Counter

	recoveryDuration prometheus.Histogram
	recoveryMessages *prometheus.CounterVec
	recovering       prometheus.Gauge

	snapshotRebuildDuration prometheus.Histogram
	snapshotItems           prometheus.Gauge

	redisSnapshotSaveErrors prometheus.Counter
	redisSnapshotLoadErrors prometheus.Counter
}

func NewRegistry() *Registry {
	r := &Registry{
		registry: prometheus.NewRegistry(),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "top_queries_http_requests_total",
			Help: "HTTP requests by method, path and status.",
		}, []string{"method", "path", "status"}),
		httpRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "top_queries_http_request_duration_seconds",
			Help:    "HTTP request duration by method, path and status.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "path", "status"}),
		kafkaMessages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "top_queries_kafka_messages_total",
			Help: "Kafka messages processed by result and reason.",
		}, []string{"result", "reason"}),
		kafkaCommits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "top_queries_kafka_commits_total",
			Help: "Kafka message commits.",
		}),
		kafkaFetchErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "top_queries_kafka_fetch_errors_total",
			Help: "Kafka fetch errors.",
		}),
		kafkaCommitErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "top_queries_kafka_commit_errors_total",
			Help: "Kafka commit errors.",
		}),
		recoveryDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "top_queries_recovery_duration_seconds",
			Help:    "Kafka recovery duration.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60},
		}),
		recoveryMessages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "top_queries_recovery_messages_total",
			Help: "Kafka messages processed during recovery by result.",
		}, []string{"result"}),
		recovering: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "top_queries_recovering",
			Help: "Whether the service is recovering from Kafka replay.",
		}),
		snapshotRebuildDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "top_queries_snapshot_rebuild_duration_seconds",
			Help:    "Snapshot rebuild duration.",
			Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		}),
		snapshotItems: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "top_queries_snapshot_items",
			Help: "Number of items in the latest top snapshot.",
		}),
		redisSnapshotSaveErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "top_queries_redis_snapshot_save_errors_total",
			Help: "Redis fallback snapshot save errors.",
		}),
		redisSnapshotLoadErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "top_queries_redis_snapshot_load_errors_total",
			Help: "Redis fallback snapshot load errors.",
		}),
	}

	r.registry.MustRegister(
		r.httpRequests,
		r.httpRequestDuration,
		r.kafkaMessages,
		r.kafkaCommits,
		r.kafkaFetchErrors,
		r.kafkaCommitErrors,
		r.recoveryDuration,
		r.recoveryMessages,
		r.recovering,
		r.snapshotRebuildDuration,
		r.snapshotItems,
		r.redisSnapshotSaveErrors,
		r.redisSnapshotLoadErrors,
	)

	return r
}

func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{})
}

func (r *Registry) ObserveHTTPRequest(method, path string, status int, duration time.Duration) {
	statusLabel := strconv.Itoa(status)
	r.httpRequests.WithLabelValues(method, path, statusLabel).Inc()
	r.httpRequestDuration.WithLabelValues(method, path, statusLabel).Observe(duration.Seconds())
}

func (r *Registry) ObserveKafkaResult(result processor.Result) {
	reason := result.Reason
	if reason == "" {
		reason = "unknown"
	}
	r.kafkaMessages.WithLabelValues(kafkaResult(result), reason).Inc()
}

func (r *Registry) ObserveKafkaCommit() {
	r.kafkaCommits.Inc()
}

func (r *Registry) ObserveKafkaFetchError() {
	r.kafkaFetchErrors.Inc()
}

func (r *Registry) ObserveKafkaCommitError() {
	r.kafkaCommitErrors.Inc()
}

func (r *Registry) ObserveRecovery(duration time.Duration, accepted, dropped, retryable int64) {
	r.recoveryDuration.Observe(duration.Seconds())
	addCounter(r.recoveryMessages.WithLabelValues(kafkaResultAccepted), accepted)
	addCounter(r.recoveryMessages.WithLabelValues(kafkaResultDropped), dropped)
	addCounter(r.recoveryMessages.WithLabelValues(kafkaResultRetryable), retryable)
}

func (r *Registry) SetRecovering(recovering bool) {
	if recovering {
		r.recovering.Set(1)
		return
	}
	r.recovering.Set(0)
}

func (r *Registry) ObserveSnapshotRebuild(duration time.Duration, items int) {
	r.snapshotRebuildDuration.Observe(duration.Seconds())
	r.snapshotItems.Set(float64(items))
}

func (r *Registry) ObserveRedisSnapshotSaveError() {
	r.redisSnapshotSaveErrors.Inc()
}

func (r *Registry) ObserveRedisSnapshotLoadError() {
	r.redisSnapshotLoadErrors.Inc()
}

func kafkaResult(result processor.Result) string {
	switch {
	case result.Accepted:
		return kafkaResultAccepted
	case result.Retryable:
		return kafkaResultRetryable
	case result.Dropped:
		return kafkaResultDropped
	default:
		return kafkaResultUnknown
	}
}

func addCounter(counter prometheus.Counter, value int64) {
	if value <= 0 {
		return
	}
	counter.Add(float64(value))
}
