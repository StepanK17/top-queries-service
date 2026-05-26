package httpserver

import "testing"

func TestReadinessStartsNotReady(t *testing.T) {
	readiness := NewReadiness()

	if readiness.IsReady() {
		t.Fatal("IsReady() = true, want false")
	}

	readiness.SetReady(true)
	if !readiness.IsReady() {
		t.Fatal("IsReady() = false, want true after SetReady(true)")
	}
}
