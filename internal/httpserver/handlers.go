package httpserver

import (
	"net/http"
)

func handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
	})
}

func handleReadyz(readiness ReadyProvider) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if readiness == nil || !readiness.IsReady() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status": "not_ready",
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"status":     "ready",
			"started_at": readiness.StartedAt().Format(timeFormat),
		})
	}
}
