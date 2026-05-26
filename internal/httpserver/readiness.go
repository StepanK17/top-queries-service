package httpserver

import (
	"sync/atomic"
	"time"
)

type Readiness struct {
	ready     atomic.Bool
	startedAt time.Time
}

type ReadyProvider interface {
	IsReady() bool
	StartedAt() time.Time
}

func NewReadiness() *Readiness {
	r := &Readiness{
		startedAt: time.Now().UTC(),
	}
	r.ready.Store(false)

	return r
}

func (r *Readiness) IsReady() bool {
	return r.ready.Load()
}

func (r *Readiness) SetReady(ready bool) {
	r.ready.Store(ready)
}

func (r *Readiness) StartedAt() time.Time {
	return r.startedAt
}
