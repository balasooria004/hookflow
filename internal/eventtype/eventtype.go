// Package eventtype validates event type names and subscription patterns and
// computes which patterns match a given event type.
//
// Event types are dot-separated lowercase segments, e.g. "payment.completed".
// Endpoints subscribe with exact types, prefix wildcards ("order.*", which
// matches "order.created" and "order.item.added") or "*" (everything).
package eventtype

import (
	"regexp"
	"strings"
)

// MaxLength bounds event type and pattern length (matches the DB constraint).
const MaxLength = 128

// Wildcard subscribes to every event type.
const Wildcard = "*"

var (
	typeRe   = regexp.MustCompile(`^[a-z0-9_]+(\.[a-z0-9_]+)+$`)
	prefixRe = regexp.MustCompile(`^[a-z0-9_]+(\.[a-z0-9_]+)*\.\*$`)
)

// ValidType reports whether s is a well-formed event type.
func ValidType(s string) bool {
	return len(s) <= MaxLength && typeRe.MatchString(s)
}

// ValidPattern reports whether s is a valid subscription pattern.
func ValidPattern(s string) bool {
	if s == Wildcard {
		return true
	}
	return len(s) <= MaxLength && (typeRe.MatchString(s) || prefixRe.MatchString(s))
}

// MatchingPatterns returns every pattern that matches eventType:
// "a.b.c" → ["a.b.c", "a.b.*", "a.*", "*"]. Fan-out uses it with an array
// overlap (&&) query, so matching is a single indexed SQL predicate.
func MatchingPatterns(eventType string) []string {
	parts := strings.Split(eventType, ".")
	patterns := make([]string, 0, len(parts)+1)
	patterns = append(patterns, eventType)
	for i := len(parts) - 1; i >= 1; i-- {
		patterns = append(patterns, strings.Join(parts[:i], ".")+".*")
	}
	return append(patterns, Wildcard)
}
