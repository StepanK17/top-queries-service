package policy

import (
	"errors"
	"slices"
	"strings"
	"sync"
)

const (
	MatchExact = "exact"
	MatchToken = "token"
)

var (
	ErrInvalidRuleID    = errors.New("invalid rule id")
	ErrInvalidTerm      = errors.New("invalid term")
	ErrInvalidMatchType = errors.New("invalid match type")
	ErrRuleExists       = errors.New("rule already exists")
	ErrRuleNotFound     = errors.New("rule not found")
)

type StopListRule struct {
	ID        string `json:"id"`
	Term      string `json:"term"`
	MatchType string `json:"match_type"`
	Reason    string `json:"reason,omitempty"`
}

type StopList struct {
	mu    sync.RWMutex
	rules map[string]StopListRule
}

func NewStopList() *StopList {
	return &StopList{
		rules: make(map[string]StopListRule),
	}
}

func (s *StopList) Allow(query string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, rule := range s.rules {
		if ruleMatches(rule, query) {
			return false
		}
	}

	return true
}

func (s *StopList) Add(rule StopListRule) error {
	normalized, err := normalizeRule(rule)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.rules[normalized.ID]; ok {
		return ErrRuleExists
	}

	s.rules[normalized.ID] = normalized
	return nil
}

func (s *StopList) Delete(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrInvalidRuleID
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.rules[id]; !ok {
		return ErrRuleNotFound
	}

	delete(s.rules, id)
	return nil
}

func (s *StopList) List() []StopListRule {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rules := make([]StopListRule, 0, len(s.rules))
	for _, rule := range s.rules {
		rules = append(rules, rule)
	}

	slices.SortFunc(rules, func(a, b StopListRule) int {
		return strings.Compare(a.ID, b.ID)
	})

	return rules
}

func normalizeRule(rule StopListRule) (StopListRule, error) {
	rule.ID = strings.TrimSpace(rule.ID)
	rule.Term = strings.ToLower(strings.TrimSpace(rule.Term))
	rule.MatchType = strings.ToLower(strings.TrimSpace(rule.MatchType))
	rule.Reason = strings.TrimSpace(rule.Reason)

	if rule.ID == "" {
		return StopListRule{}, ErrInvalidRuleID
	}
	if rule.Term == "" {
		return StopListRule{}, ErrInvalidTerm
	}
	if rule.MatchType != MatchExact && rule.MatchType != MatchToken {
		return StopListRule{}, ErrInvalidMatchType
	}

	return rule, nil
}

func ruleMatches(rule StopListRule, query string) bool {
	query = strings.ToLower(strings.TrimSpace(query))
	switch rule.MatchType {
	case MatchExact:
		return query == rule.Term
	case MatchToken:
		return tokenMatch(query, rule.Term)
	default:
		return false
	}
}

func tokenMatch(query, term string) bool {
	for _, token := range strings.Fields(query) {
		if token == term {
			return true
		}
	}
	return false
}
