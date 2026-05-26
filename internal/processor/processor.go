package processor

import (
	"context"
	"errors"
	"time"

	"github.com/StepanK17/top-queries-service/internal/abuse"
	"github.com/StepanK17/top-queries-service/internal/aggregator"
	"github.com/StepanK17/top-queries-service/internal/search"
)

const (
	ReasonProcessed       = "processed"
	ReasonContextCanceled = "context_canceled"
	ReasonDecodeError     = "decode_error"
	ReasonDuplicateEvent  = "duplicate_event"
	ReasonStopList        = "stop_list"
	ReasonAggregatorError = "aggregator_error"
)

var (
	ErrMissingAggregator    = errors.New("missing aggregator")
	ErrMissingAbuseDetector = errors.New("missing abuse detector")
)

type Aggregator interface {
	Add(event aggregator.CountedQuery, now time.Time) error
}

type QueryPolicy interface {
	Allow(query string) bool
}

type QueryPolicyFunc func(query string) bool

func (f QueryPolicyFunc) Allow(query string) bool {
	return f(query)
}

type Deduplicator interface {
	SeenOrAdd(eventID string, now time.Time) bool
	Forget(eventID string)
}

type abuseRollbacker interface {
	Rollback(event abuse.Event, now time.Time)
}

type noopDeduplicator struct{}

func (noopDeduplicator) SeenOrAdd(string, time.Time) bool {
	return false
}

func (noopDeduplicator) Forget(string) {}

type Config struct {
	Validation search.ValidationConfig
}

type Dependencies struct {
	Aggregator    Aggregator
	QueryPolicy   QueryPolicy
	AbuseDetector abuse.AbuseDetector
	Deduplicator  Deduplicator
}

type Result struct {
	Accepted  bool
	Dropped   bool
	Retryable bool
	Reason    string
	Query     string
	Weight    int64
	SourceKey string
	Err       error
}

type Processor struct {
	aggregator    Aggregator
	queryPolicy   QueryPolicy
	abuseDetector abuse.AbuseDetector
	deduplicator  Deduplicator
	validation    search.ValidationConfig
}

func New(deps Dependencies, cfg Config) (*Processor, error) {
	if deps.Aggregator == nil {
		return nil, ErrMissingAggregator
	}
	if deps.AbuseDetector == nil {
		return nil, ErrMissingAbuseDetector
	}
	if deps.QueryPolicy == nil {
		deps.QueryPolicy = QueryPolicyFunc(func(string) bool { return true })
	}
	if deps.Deduplicator == nil {
		deps.Deduplicator = noopDeduplicator{}
	}

	return &Processor{
		aggregator:    deps.Aggregator,
		queryPolicy:   deps.QueryPolicy,
		abuseDetector: deps.AbuseDetector,
		deduplicator:  deps.Deduplicator,
		validation:    normalizeValidationConfig(cfg.Validation),
	}, nil
}

func (p *Processor) Process(ctx context.Context, data []byte, now time.Time) Result {
	if err := ctx.Err(); err != nil {
		return Result{
			Retryable: true,
			Reason:    ReasonContextCanceled,
			Err:       err,
		}
	}

	event, err := search.DecodeSearchEvent(data)
	if err != nil {
		return Result{
			Dropped: true,
			Reason:  ReasonDecodeError,
			Err:     err,
		}
	}

	normalizedQuery := search.NormalizeQuery(event.Query)
	if err := search.ValidateSearchEvent(event, normalizedQuery, now, p.validation); err != nil {
		return Result{
			Dropped: true,
			Reason:  validationReason(err),
			Query:   normalizedQuery,
			Err:     err,
		}
	}

	if p.deduplicator.SeenOrAdd(event.EventID, now) {
		return Result{
			Dropped: true,
			Reason:  ReasonDuplicateEvent,
			Query:   normalizedQuery,
		}
	}

	if !p.queryPolicy.Allow(normalizedQuery) {
		return Result{
			Dropped: true,
			Reason:  ReasonStopList,
			Query:   normalizedQuery,
		}
	}

	decision := p.abuseDetector.Evaluate(abuse.Event{
		Query:     normalizedQuery,
		UserID:    event.UserID,
		SessionID: event.SessionID,
		IPHash:    event.IPHash,
		Timestamp: event.Timestamp,
	}, now)
	if !decision.Allowed {
		return Result{
			Dropped:   true,
			Reason:    decision.Reason,
			Query:     normalizedQuery,
			SourceKey: decision.SourceKey,
		}
	}

	if err := p.aggregator.Add(aggregator.CountedQuery{
		Query:     normalizedQuery,
		Timestamp: event.Timestamp,
		Weight:    decision.Weight,
	}, now); err != nil {
		p.deduplicator.Forget(event.EventID)
		if rollbacker, ok := p.abuseDetector.(abuseRollbacker); ok {
			rollbacker.Rollback(abuse.Event{
				Query:     normalizedQuery,
				UserID:    event.UserID,
				SessionID: event.SessionID,
				IPHash:    event.IPHash,
				Timestamp: event.Timestamp,
			}, now)
		}
		return Result{
			Retryable: true,
			Reason:    ReasonAggregatorError,
			Query:     normalizedQuery,
			Weight:    decision.Weight,
			SourceKey: decision.SourceKey,
			Err:       err,
		}
	}

	return Result{
		Accepted:  true,
		Reason:    ReasonProcessed,
		Query:     normalizedQuery,
		Weight:    decision.Weight,
		SourceKey: decision.SourceKey,
	}
}

func normalizeValidationConfig(cfg search.ValidationConfig) search.ValidationConfig {
	defaults := search.DefaultValidationConfig()

	if cfg.MaxQueryLength != 0 {
		defaults.MaxQueryLength = cfg.MaxQueryLength
	}
	if cfg.WindowSize != 0 {
		defaults.WindowSize = cfg.WindowSize
	}
	if cfg.MaxFutureSkew != 0 {
		defaults.MaxFutureSkew = cfg.MaxFutureSkew
	}

	return defaults
}

func validationReason(err error) string {
	var validationErr search.ValidationError
	if errors.As(err, &validationErr) {
		return validationErr.Reason
	}

	return err.Error()
}
