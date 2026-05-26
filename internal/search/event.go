package search

import "time"

type SearchEvent struct {
	EventID       string    `json:"event_id"`
	Query         string    `json:"query"`
	UserID        string    `json:"user_id"`
	SessionID     string    `json:"session_id"`
	IPHash        string    `json:"ip_hash"`
	UserAgentHash string    `json:"user_agent_hash"`
	Timestamp     time.Time `json:"timestamp"`

	hasQuery     bool
	hasTimestamp bool
}

type NormalizedEvent struct {
	EventID       string
	Query         string
	UserID        string
	SessionID     string
	IPHash        string
	UserAgentHash string
	Timestamp     time.Time
}

func (e SearchEvent) WithNormalizedQuery(query string) NormalizedEvent {
	return NormalizedEvent{
		EventID:       e.EventID,
		Query:         query,
		UserID:        e.UserID,
		SessionID:     e.SessionID,
		IPHash:        e.IPHash,
		UserAgentHash: e.UserAgentHash,
		Timestamp:     e.Timestamp,
	}
}

func (e SearchEvent) HasSource() bool {
	return e.UserID != "" || e.SessionID != "" || e.IPHash != ""
}
