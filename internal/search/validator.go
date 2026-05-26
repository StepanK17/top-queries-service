package search

import (
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

const (
	ReasonMissingQuery     = "missing_query"
	ReasonEmptyQuery       = "empty_query"
	ReasonQueryTooLong     = "query_too_long"
	ReasonMissingTimestamp = "missing_timestamp"
	ReasonFutureTimestamp  = "future_timestamp"
	ReasonLateTimestamp    = "late_timestamp"
	ReasonMissingSource    = "missing_source"
)

var (
	ErrMissingQuery     = errors.New("missing query")
	ErrEmptyQuery       = errors.New("empty query")
	ErrQueryTooLong     = errors.New("query too long")
	ErrMissingTimestamp = errors.New("missing timestamp")
	ErrFutureTimestamp  = errors.New("future timestamp")
	ErrLateTimestamp    = errors.New("late timestamp")
	ErrMissingSource    = errors.New("missing source")
)

type ValidationConfig struct {
	MaxQueryLength int
	WindowSize     time.Duration
	MaxFutureSkew  time.Duration
}

func DefaultValidationConfig() ValidationConfig {
	return ValidationConfig{
		MaxQueryLength: 256,
		WindowSize:     5 * time.Minute,
		MaxFutureSkew:  5 * time.Second,
	}
}

type ValidationError struct {
	Reason string
	Err    error
}

func (e ValidationError) Error() string {
	return fmt.Sprintf("%s: %v", e.Reason, e.Err)
}

func (e ValidationError) Unwrap() error {
	return e.Err
}

func ValidateSearchEvent(event SearchEvent, normalizedQuery string, now time.Time, cfg ValidationConfig) error {
	if !event.hasQuery {
		return ValidationError{Reason: ReasonMissingQuery, Err: ErrMissingQuery}
	}
	if normalizedQuery == "" {
		return ValidationError{Reason: ReasonEmptyQuery, Err: ErrEmptyQuery}
	}
	if cfg.MaxQueryLength > 0 && utf8.RuneCountInString(normalizedQuery) > cfg.MaxQueryLength {
		return ValidationError{Reason: ReasonQueryTooLong, Err: ErrQueryTooLong}
	}
	if !event.hasTimestamp {
		return ValidationError{Reason: ReasonMissingTimestamp, Err: ErrMissingTimestamp}
	}
	if event.Timestamp.After(now.Add(cfg.MaxFutureSkew)) {
		return ValidationError{Reason: ReasonFutureTimestamp, Err: ErrFutureTimestamp}
	}
	if event.Timestamp.Before(now.Add(-cfg.WindowSize)) {
		return ValidationError{Reason: ReasonLateTimestamp, Err: ErrLateTimestamp}
	}
	if !event.HasSource() {
		return ValidationError{Reason: ReasonMissingSource, Err: ErrMissingSource}
	}

	return nil
}
