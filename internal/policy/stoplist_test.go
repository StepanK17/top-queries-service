package policy

import (
	"errors"
	"reflect"
	"testing"
)

func TestStopListAllowExact(t *testing.T) {
	stopList := NewStopList()
	if err := stopList.Add(StopListRule{ID: "r1", Term: "казино", MatchType: MatchExact}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	if stopList.Allow("казино") {
		t.Fatal("Allow(exact term) = true, want false")
	}
	if !stopList.Allow("купить казино") {
		t.Fatal("Allow(non exact query) = false, want true")
	}
}

func TestStopListAllowToken(t *testing.T) {
	stopList := NewStopList()
	if err := stopList.Add(StopListRule{ID: "r1", Term: "казино", MatchType: MatchToken}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	if stopList.Allow("купить казино онлайн") {
		t.Fatal("Allow(token query) = true, want false")
	}
	if !stopList.Allow("казинок") {
		t.Fatal("Allow(partial token) = false, want true")
	}
}

func TestStopListNormalizesRule(t *testing.T) {
	stopList := NewStopList()
	if err := stopList.Add(StopListRule{ID: " r1 ", Term: " Casino ", MatchType: " TOKEN ", Reason: " test "}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	rules := stopList.List()
	want := []StopListRule{{ID: "r1", Term: "casino", MatchType: MatchToken, Reason: "test"}}
	if !reflect.DeepEqual(rules, want) {
		t.Fatalf("rules = %+v, want %+v", rules, want)
	}
}

func TestStopListAddValidation(t *testing.T) {
	tests := []struct {
		name string
		rule StopListRule
		want error
	}{
		{
			name: "empty id",
			rule: StopListRule{Term: "term", MatchType: MatchExact},
			want: ErrInvalidRuleID,
		},
		{
			name: "empty term",
			rule: StopListRule{ID: "r1", MatchType: MatchExact},
			want: ErrInvalidTerm,
		},
		{
			name: "invalid match type",
			rule: StopListRule{ID: "r1", Term: "term", MatchType: "regex"},
			want: ErrInvalidMatchType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stopList := NewStopList()
			if err := stopList.Add(tt.rule); !errors.Is(err, tt.want) {
				t.Fatalf("Add() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestStopListAddDuplicate(t *testing.T) {
	stopList := NewStopList()
	rule := StopListRule{ID: "r1", Term: "term", MatchType: MatchExact}
	if err := stopList.Add(rule); err != nil {
		t.Fatalf("Add() error = %v", err)
	}
	if err := stopList.Add(rule); !errors.Is(err, ErrRuleExists) {
		t.Fatalf("Add() duplicate error = %v, want %v", err, ErrRuleExists)
	}
}

func TestStopListDelete(t *testing.T) {
	stopList := NewStopList()
	if err := stopList.Add(StopListRule{ID: "r1", Term: "term", MatchType: MatchExact}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	if err := stopList.Delete("r1"); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if !stopList.Allow("term") {
		t.Fatal("Allow(term) = false after delete, want true")
	}
}

func TestStopListDeleteNotFound(t *testing.T) {
	stopList := NewStopList()
	if err := stopList.Delete("missing"); !errors.Is(err, ErrRuleNotFound) {
		t.Fatalf("Delete() error = %v, want %v", err, ErrRuleNotFound)
	}
}
