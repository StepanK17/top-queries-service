package httpserver

import (
	"net/http"
	"time"
)

type MetricsProvider interface {
	Handler() http.Handler
}

type HTTPMetrics interface {
	ObserveHTTPRequest(method, path string, status int, duration time.Duration)
}

func handleMetrics(provider MetricsProvider) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if provider == nil {
			w.WriteHeader(http.StatusOK)
			return
		}

		provider.Handler().ServeHTTP(w, r)
	}
}
