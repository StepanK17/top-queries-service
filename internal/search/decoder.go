package search

import (
	"encoding/json"
	"fmt"
	"time"
)

type eventPayload struct {
	EventID       string     `json:"event_id"`
	Query         *string    `json:"query"`
	UserID        string     `json:"user_id"`
	SessionID     string     `json:"session_id"`
	IPHash        string     `json:"ip_hash"`
	UserAgentHash string     `json:"user_agent_hash"`
	Timestamp     *time.Time `json:"timestamp"`
}

func DecodeSearchEvent(data []byte) (SearchEvent, error) {
	var payload eventPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return SearchEvent{}, fmt.Errorf("decode search event: %w", err)
	}

	event := SearchEvent{
		EventID:       payload.EventID,
		UserID:        payload.UserID,
		SessionID:     payload.SessionID,
		IPHash:        payload.IPHash,
		UserAgentHash: payload.UserAgentHash,
		hasQuery:      payload.Query != nil,
		hasTimestamp:  payload.Timestamp != nil,
	}

	if payload.Query != nil {
		event.Query = *payload.Query
	}
	if payload.Timestamp != nil {
		event.Timestamp = *payload.Timestamp
	}

	return event, nil
}
