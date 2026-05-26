package httpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/StepanK17/top-queries-service/internal/policy"
)

func TestHandleListStopList(t *testing.T) {
	stopList := policy.NewStopList()
	if err := stopList.Add(policy.StopListRule{ID: "r1", Term: "казино", MatchType: policy.MatchToken}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	handler := handleListStopList(stopList)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/stop-list", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}

	var response stopListResponse
	decodeResponse(t, recorder, &response)
	if len(response.Items) != 1 {
		t.Fatalf("len(Items) = %d, want 1", len(response.Items))
	}
	if response.Items[0].ID != "r1" {
		t.Fatalf("Items[0].ID = %q, want r1", response.Items[0].ID)
	}
}

func TestHandleAddStopListRule(t *testing.T) {
	stopList := policy.NewStopList()
	calls := 0
	handler := handleAddStopListRule(stopList, func() { calls++ }, defaultStopListMaxBodyBytes)

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/stop-list", strings.NewReader(`{
		"id": "r1",
		"term": "казино",
		"match_type": "token",
		"reason": "restricted"
	}`))
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusCreated)
	}
	if calls != 1 {
		t.Fatalf("onChange calls = %d, want 1", calls)
	}
	if stopList.Allow("купить казино") {
		t.Fatal("stop-list rule was not added")
	}
}

func TestHandleAddStopListRuleInvalidJSON(t *testing.T) {
	handler := handleAddStopListRule(policy.NewStopList(), nil, defaultStopListMaxBodyBytes)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/stop-list", strings.NewReader(`{`)))

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestHandleAddStopListRuleValidationError(t *testing.T) {
	handler := handleAddStopListRule(policy.NewStopList(), nil, defaultStopListMaxBodyBytes)

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/stop-list", strings.NewReader(`{
		"id": "r1",
		"term": "казино",
		"match_type": "regex"
	}`))
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestHandleAddStopListRuleDuplicate(t *testing.T) {
	stopList := policy.NewStopList()
	if err := stopList.Add(policy.StopListRule{ID: "r1", Term: "казино", MatchType: policy.MatchToken}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	handler := handleAddStopListRule(stopList, nil, defaultStopListMaxBodyBytes)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/stop-list", strings.NewReader(`{
		"id": "r1",
		"term": "казино",
		"match_type": "token"
	}`))
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
}

func TestHandleAddStopListRuleBodyTooLarge(t *testing.T) {
	handler := handleAddStopListRule(policy.NewStopList(), nil, 8)

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/stop-list", strings.NewReader(`{"id":"r1"}`))
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestHandleDeleteStopListRule(t *testing.T) {
	stopList := policy.NewStopList()
	if err := stopList.Add(policy.StopListRule{ID: "r1", Term: "казино", MatchType: policy.MatchToken}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	calls := 0
	handler := handleDeleteStopListRule(stopList, func() { calls++ })

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/v1/stop-list/r1", nil)
	request.SetPathValue("id", "r1")
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
	if calls != 1 {
		t.Fatalf("onChange calls = %d, want 1", calls)
	}
	if !stopList.Allow("купить казино") {
		t.Fatal("stop-list rule was not deleted")
	}
}

func TestHandleDeleteStopListRuleNotFound(t *testing.T) {
	handler := handleDeleteStopListRule(policy.NewStopList(), nil)

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/v1/stop-list/missing", nil)
	request.SetPathValue("id", "missing")
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNotFound)
	}

	var response errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Error.Code != errorCodeStopListRuleNotFound {
		t.Fatalf("error code = %q, want %q", response.Error.Code, errorCodeStopListRuleNotFound)
	}
}
