package search

import (
	"strings"
	"unicode"
)

func NormalizeQuery(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}

	var b strings.Builder
	b.Grow(len(raw))

	lastWasSpace := false
	for _, r := range raw {
		if unicode.IsSpace(r) {
			if !lastWasSpace && b.Len() > 0 {
				b.WriteByte(' ')
				lastWasSpace = true
			}
			continue
		}
		if unicode.IsControl(r) {
			continue
		}

		b.WriteRune(unicode.ToLower(r))
		lastWasSpace = false
	}

	return strings.TrimSpace(b.String())
}
