package search

import (
	"testing"
	"time"
)

func TestDecodeSearchEvent(t *testing.T) {
	data := []byte(`{
		"event_id": "evt-1",
		"query": " IPhone 15 ",
		"user_id": "u1",
		"session_id": "s1",
		"ip_hash": "sha256:abc",
		"user_agent_hash": "sha256:ua",
		"timestamp": "2026-05-24T12:00:00Z"
	}`)

	event, err := DecodeSearchEvent(data)
	if err != nil {
		t.Fatalf("DecodeSearchEvent() error = %v", err)
	}

	if event.EventID != "evt-1" {
		t.Fatalf("EventID = %q", event.EventID)
	}
	if event.Query != " IPhone 15 " {
		t.Fatalf("Query = %q", event.Query)
	}
	if !event.hasQuery {
		t.Fatal("hasQuery = false")
	}
	if !event.hasTimestamp {
		t.Fatal("hasTimestamp = false")
	}
	if !event.Timestamp.Equal(time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("Timestamp = %s", event.Timestamp)
	}
}

func TestDecodeSearchEventInvalidJSON(t *testing.T) {
	if _, err := DecodeSearchEvent([]byte(`{"query":`)); err == nil {
		t.Fatal("DecodeSearchEvent() error = nil")
	}
}
