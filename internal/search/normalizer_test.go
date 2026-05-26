package search

import "testing"

func TestNormalizeQuery(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "trim lowercase collapse spaces",
			raw:  "  IPhone   15  ",
			want: "iphone 15",
		},
		{
			name: "unicode lowercase",
			raw:  "  КРОССОВКИ   Nike ",
			want: "кроссовки nike",
		},
		{
			name: "remove control characters",
			raw:  "lego\u0000\t  technic\n",
			want: "lego technic",
		},
		{
			name: "empty",
			raw:  " \t\n ",
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NormalizeQuery(tt.raw); got != tt.want {
				t.Fatalf("NormalizeQuery(%q) = %q, want %q", tt.raw, got, tt.want)
			}
		})
	}
}
