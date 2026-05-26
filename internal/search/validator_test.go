package search

import (
	"errors"
	"testing"
	"time"
)

func TestValidateSearchEvent(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	event := mustDecodeEvent(t, `{
		"event_id": "evt-1",
		"query": " IPhone 15 ",
		"session_id": "s1",
		"timestamp": "2026-05-24T11:59:59Z"
	}`)

	normalized := NormalizeQuery(event.Query)
	if err := ValidateSearchEvent(event, normalized, now, DefaultValidationConfig()); err != nil {
		t.Fatalf("ValidateSearchEvent() error = %v", err)
	}
}

func TestValidateSearchEventErrors(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	cfg := DefaultValidationConfig()
	cfg.MaxQueryLength = 10

	tests := []struct {
		name       string
		payload    string
		normalized string
		wantErr    error
		wantReason string
	}{
		{
			name: "missing query",
			payload: `{
				"session_id": "s1",
				"timestamp": "2026-05-24T11:59:59Z"
			}`,
			normalized: "",
			wantErr:    ErrMissingQuery,
			wantReason: ReasonMissingQuery,
		},
		{
			name: "empty query",
			payload: `{
				"query": "   ",
				"session_id": "s1",
				"timestamp": "2026-05-24T11:59:59Z"
			}`,
			normalized: "",
			wantErr:    ErrEmptyQuery,
			wantReason: ReasonEmptyQuery,
		},
		{
			name: "query too long",
			payload: `{
				"query": "very long iphone query",
				"session_id": "s1",
				"timestamp": "2026-05-24T11:59:59Z"
			}`,
			normalized: "very long iphone query",
			wantErr:    ErrQueryTooLong,
			wantReason: ReasonQueryTooLong,
		},
		{
			name: "missing timestamp",
			payload: `{
				"query": "iphone",
				"session_id": "s1"
			}`,
			normalized: "iphone",
			wantErr:    ErrMissingTimestamp,
			wantReason: ReasonMissingTimestamp,
		},
		{
			name: "future timestamp",
			payload: `{
				"query": "iphone",
				"session_id": "s1",
				"timestamp": "2026-05-24T12:00:06Z"
			}`,
			normalized: "iphone",
			wantErr:    ErrFutureTimestamp,
			wantReason: ReasonFutureTimestamp,
		},
		{
			name: "late timestamp",
			payload: `{
				"query": "iphone",
				"session_id": "s1",
				"timestamp": "2026-05-24T11:54:59Z"
			}`,
			normalized: "iphone",
			wantErr:    ErrLateTimestamp,
			wantReason: ReasonLateTimestamp,
		},
		{
			name: "missing source",
			payload: `{
				"query": "iphone",
				"timestamp": "2026-05-24T11:59:59Z"
			}`,
			normalized: "iphone",
			wantErr:    ErrMissingSource,
			wantReason: ReasonMissingSource,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := mustDecodeEvent(t, tt.payload)
			err := ValidateSearchEvent(event, tt.normalized, now, cfg)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateSearchEvent() error = %v, want %v", err, tt.wantErr)
			}

			var validationErr ValidationError
			if !errors.As(err, &validationErr) {
				t.Fatalf("ValidateSearchEvent() error type = %T, want ValidationError", err)
			}
			if validationErr.Reason != tt.wantReason {
				t.Fatalf("Reason = %q, want %q", validationErr.Reason, tt.wantReason)
			}
		})
	}
}

func mustDecodeEvent(t *testing.T, payload string) SearchEvent {
	t.Helper()

	event, err := DecodeSearchEvent([]byte(payload))
	if err != nil {
		t.Fatalf("DecodeSearchEvent() error = %v", err)
	}

	return event
}
