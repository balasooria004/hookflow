// Package httpx contains HTTP helpers shared by all handlers: JSON responses,
// the uniform error envelope and strict JSON request decoding.
package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"hookflow/internal/apperr"
	"hookflow/internal/pagination"
	"hookflow/internal/reqctx"
)

// Error codes used in the error envelope. Clients branch on these, not on messages.
const (
	CodeBadRequest         = "bad_request"
	CodeValidationFailed   = "validation_failed"
	CodeUnauthenticated    = "unauthenticated"
	CodeForbidden          = "forbidden"
	CodeNotFound           = "not_found"
	CodeMethodNotAllowed   = "method_not_allowed"
	CodeConflict           = "conflict"
	CodePayloadTooLarge    = "payload_too_large"
	CodeUnsupportedMedia   = "unsupported_media_type"
	CodeRateLimited        = "rate_limited"
	CodeInternal           = "internal_error"
	CodeServiceUnavailable = "service_unavailable"
)

// FieldError describes a problem with one request field.
type FieldError = apperr.FieldError

// APIError is the body of every error response.
type APIError struct {
	Code      string       `json:"code"`
	Message   string       `json:"message"`
	Details   []FieldError `json:"details,omitempty"`
	RequestID string       `json:"request_id,omitempty"`
}

type errorEnvelope struct {
	Error APIError `json:"error"`
}

// WithRequestID stores the request ID in ctx.
func WithRequestID(ctx context.Context, id string) context.Context {
	return reqctx.WithRequestID(ctx, id)
}

// RequestID returns the request ID stored in ctx, or "".
func RequestID(ctx context.Context) string {
	return reqctx.RequestID(ctx)
}

// WriteServiceError maps an error returned by a service to a response.
// *apperr.Error values are shown to the client; anything else is logged and
// reported as a generic 500 so internal details never leak.
func WriteServiceError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	var ae *apperr.Error
	if !errors.As(err, &ae) {
		WriteInternalError(w, r, logger, err)
		return
	}
	status := http.StatusInternalServerError
	switch ae.Kind {
	case apperr.KindInvalid:
		status = http.StatusUnprocessableEntity
	case apperr.KindNotFound:
		status = http.StatusNotFound
	case apperr.KindConflict:
		status = http.StatusConflict
	case apperr.KindUnauthenticated:
		w.Header().Set("WWW-Authenticate", `Bearer realm="hookflow"`)
		status = http.StatusUnauthorized
	case apperr.KindForbidden:
		status = http.StatusForbidden
	case apperr.KindRateLimited:
		SetRetryAfter(w, ae.RetryAfter)
		status = http.StatusTooManyRequests
	}
	WriteError(w, r, status, ae.Code, ae.Message, ae.Fields...)
}

// SetRetryAfter writes a Retry-After header in whole seconds (at least 1).
func SetRetryAfter(w http.ResponseWriter, d time.Duration) {
	secs := int64(math.Ceil(d.Seconds()))
	if secs < 1 {
		secs = 1
	}
	w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
}

// ParsePage reads ?limit= and ?cursor= query parameters.
func ParsePage(r *http.Request) (pagination.Params, error) {
	p := pagination.Params{Limit: pagination.DefaultLimit}
	q := r.URL.Query()
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > pagination.MaxLimit {
			return p, apperr.Invalid("invalid query parameter",
				FieldError{Field: "limit", Issue: fmt.Sprintf("must be an integer between 1 and %d", pagination.MaxLimit)})
		}
		p.Limit = n
	}
	c, err := pagination.Decode(q.Get("cursor"))
	if err != nil {
		return p, apperr.Invalid("invalid query parameter", FieldError{Field: "cursor", Issue: "is not a valid cursor"})
	}
	p.After = c
	return p, nil
}

// URLParamUUID parses a UUID path parameter. Malformed IDs are reported as
// 404, exactly like IDs that do not exist.
func URLParamUUID(r *http.Request, name, resource string) (uuid.UUID, error) {
	id, err := uuid.Parse(chi.URLParam(r, name))
	if err != nil {
		return uuid.Nil, apperr.NotFound(resource)
	}
	return id, nil
}

// WriteJSON writes v as JSON with the given status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		// Only reachable through a programming error (unmarshalable type).
		http.Error(w, `{"error":{"code":"internal_error","message":"failed to encode response"}}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(body)
	_, _ = w.Write([]byte("\n"))
}

// WriteError writes the uniform error envelope.
func WriteError(w http.ResponseWriter, r *http.Request, status int, code, message string, details ...FieldError) {
	WriteJSON(w, status, errorEnvelope{Error: APIError{
		Code:      code,
		Message:   message,
		Details:   details,
		RequestID: RequestID(r.Context()),
	}})
}

// WriteInternalError logs err with request context and writes a generic 500.
// Internal error details are never returned to clients.
func WriteInternalError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	logger.ErrorContext(r.Context(), "internal error",
		"error", err, "request_id", RequestID(r.Context()), "method", r.Method, "path", r.URL.Path)
	WriteError(w, r, http.StatusInternalServerError, CodeInternal, "an internal error occurred")
}

// DecodeError is returned by DecodeJSON; Status and Code map it to a response.
type DecodeError struct {
	Status  int
	Code    string
	Message string
}

func (e *DecodeError) Error() string { return e.Message }

// WriteDecodeError writes the response for an error returned by DecodeJSON.
func WriteDecodeError(w http.ResponseWriter, r *http.Request, err error) {
	var de *DecodeError
	if errors.As(err, &de) {
		WriteError(w, r, de.Status, de.Code, de.Message)
		return
	}
	WriteError(w, r, http.StatusBadRequest, CodeBadRequest, "invalid request body")
}

// DecodeJSON strictly decodes a single JSON object from the request body into
// dst: the content type must be JSON, the body is limited to maxBytes,
// unknown fields are rejected and trailing data is an error.
func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		mt, _, err := mime.ParseMediaType(ct)
		if err != nil || mt != "application/json" {
			return &DecodeError{http.StatusUnsupportedMediaType, CodeUnsupportedMedia, "Content-Type must be application/json"}
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		return translateDecodeError(err, maxBytes)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return translateDecodeError(err, maxBytes)
		}
		return &DecodeError{http.StatusBadRequest, CodeBadRequest, "request body must contain a single JSON object"}
	}
	return nil
}

func translateDecodeError(err error, maxBytes int64) error {
	var (
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
		maxErr    *http.MaxBytesError
	)
	switch {
	case errors.As(err, &maxErr):
		return &DecodeError{http.StatusRequestEntityTooLarge, CodePayloadTooLarge,
			fmt.Sprintf("request body must not exceed %d bytes", maxBytes)}
	case errors.As(err, &syntaxErr):
		return &DecodeError{http.StatusBadRequest, CodeBadRequest,
			fmt.Sprintf("malformed JSON at byte offset %d", syntaxErr.Offset)}
	case errors.Is(err, io.ErrUnexpectedEOF):
		return &DecodeError{http.StatusBadRequest, CodeBadRequest, "malformed JSON"}
	case errors.As(err, &typeErr):
		field := typeErr.Field
		if field == "" {
			field = "body"
		}
		return &DecodeError{http.StatusBadRequest, CodeBadRequest,
			fmt.Sprintf("field %q has the wrong type", field)}
	case errors.Is(err, io.EOF):
		return &DecodeError{http.StatusBadRequest, CodeBadRequest, "request body must not be empty"}
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		field := strings.TrimPrefix(err.Error(), "json: unknown field ")
		return &DecodeError{http.StatusBadRequest, CodeBadRequest, fmt.Sprintf("unknown field %s", field)}
	default:
		return &DecodeError{http.StatusBadRequest, CodeBadRequest, "invalid request body"}
	}
}
