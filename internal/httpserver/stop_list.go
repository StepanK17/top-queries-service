package httpserver

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/StepanK17/top-queries-service/internal/policy"
)

const (
	errorCodeInvalidStopListRule  = "invalid_stop_list_rule"
	errorCodeStopListRuleExists   = "stop_list_rule_exists"
	errorCodeStopListRuleNotFound = "stop_list_rule_not_found"
)

type stopListResponse struct {
	Items []policy.StopListRule `json:"items"`
}

func handleListStopList(stopList *policy.StopList) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if stopList == nil {
			writeJSON(w, http.StatusOK, stopListResponse{Items: []policy.StopListRule{}})
			return
		}

		writeJSON(w, http.StatusOK, stopListResponse{Items: stopList.List()})
	}
}

func handleAddStopListRule(stopList *policy.StopList, onChange func(), maxBodyBytes int64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if maxBodyBytes <= 0 {
			maxBodyBytes = defaultStopListMaxBodyBytes
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

		var rule policy.StopListRule
		if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
			writeError(w, http.StatusBadRequest, errorCodeInvalidStopListRule, "invalid JSON body")
			return
		}
		if stopList == nil {
			writeError(w, http.StatusInternalServerError, errorCodeInvalidStopListRule, "stop-list is not configured")
			return
		}

		if err := stopList.Add(rule); err != nil {
			writeStopListError(w, err)
			return
		}

		if onChange != nil {
			onChange()
		}

		writeJSON(w, http.StatusCreated, rule)
	}
}

func handleDeleteStopListRule(stopList *policy.StopList, onChange func()) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if stopList == nil {
			writeError(w, http.StatusInternalServerError, errorCodeInvalidStopListRule, "stop-list is not configured")
			return
		}

		id := r.PathValue("id")
		if err := stopList.Delete(id); err != nil {
			writeStopListError(w, err)
			return
		}

		if onChange != nil {
			onChange()
		}

		w.WriteHeader(http.StatusNoContent)
	}
}

func writeStopListError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, policy.ErrRuleExists):
		writeError(w, http.StatusConflict, errorCodeStopListRuleExists, "stop-list rule already exists")
	case errors.Is(err, policy.ErrRuleNotFound):
		writeError(w, http.StatusNotFound, errorCodeStopListRuleNotFound, "stop-list rule not found")
	case errors.Is(err, policy.ErrInvalidRuleID):
		writeError(w, http.StatusBadRequest, errorCodeInvalidStopListRule, "rule id is required")
	case errors.Is(err, policy.ErrInvalidTerm):
		writeError(w, http.StatusBadRequest, errorCodeInvalidStopListRule, "rule term is required")
	case errors.Is(err, policy.ErrInvalidMatchType):
		writeError(w, http.StatusBadRequest, errorCodeInvalidStopListRule, "match_type must be exact or token")
	default:
		writeError(w, http.StatusInternalServerError, errorCodeInvalidStopListRule, "failed to update stop-list")
	}
}
