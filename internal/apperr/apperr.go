// Package apperr defines transport-independent domain errors. Services return
// them; the HTTP layer maps each Kind to a status code. Anything that is not an
// *Error is treated as an internal error and never shown to clients.
package apperr

import (
	"fmt"
	"time"
)

// Kind classifies an error for the transport layer.
type Kind int

const (
	KindInvalid         Kind = iota + 1 // 422
	KindNotFound                        // 404
	KindConflict                        // 409
	KindUnauthenticated                 // 401
	KindForbidden                       // 403
	KindRateLimited                     // 429
)

// FieldError describes a problem with one input field.
type FieldError struct {
	Field string `json:"field"`
	Issue string `json:"issue"`
}

// Error is a client-facing domain error.
type Error struct {
	Kind    Kind
	Code    string
	Message string
	Fields  []FieldError
	// RetryAfter is sent as the Retry-After header for KindRateLimited.
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	if len(e.Fields) == 0 {
		return e.Message
	}
	return fmt.Sprintf("%s: %v", e.Message, e.Fields)
}

// Invalid reports input that failed validation.
func Invalid(message string, fields ...FieldError) *Error {
	return &Error{Kind: KindInvalid, Code: "validation_failed", Message: message, Fields: fields}
}

// NotFound reports a missing resource. It is also used for resources that
// belong to another tenant, so existence is never leaked.
func NotFound(resource string) *Error {
	return &Error{Kind: KindNotFound, Code: "not_found", Message: resource + " not found"}
}

// Conflict reports a request that conflicts with current state.
func Conflict(code, message string) *Error {
	return &Error{Kind: KindConflict, Code: code, Message: message}
}

// Unauthenticated reports missing or invalid credentials.
func Unauthenticated(message string) *Error {
	return &Error{Kind: KindUnauthenticated, Code: "unauthenticated", Message: message}
}

// Forbidden reports an authenticated caller lacking permission.
func Forbidden(message string) *Error {
	return &Error{Kind: KindForbidden, Code: "forbidden", Message: message}
}

// RateLimited reports too many requests; retryAfter tells the client when to retry.
func RateLimited(message string, retryAfter time.Duration) *Error {
	return &Error{Kind: KindRateLimited, Code: "rate_limited", Message: message, RetryAfter: retryAfter}
}

// Fields accumulates validation problems so all of them are reported at once.
type Fields []FieldError

// Add records a problem with field.
func (f *Fields) Add(field, issue string) {
	*f = append(*f, FieldError{Field: field, Issue: issue})
}

// Err returns an Invalid error if any problems were recorded, otherwise nil.
func (f Fields) Err() error {
	if len(f) == 0 {
		return nil
	}
	return Invalid("request validation failed", f...)
}
