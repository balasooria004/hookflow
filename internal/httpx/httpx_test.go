package httpx

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type payload struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

func decode(t *testing.T, body, contentType string, max int64) (payload, error) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	if contentType != "" {
		r.Header.Set("Content-Type", contentType)
	}
	var p payload
	err := DecodeJSON(httptest.NewRecorder(), r, &p, max)
	return p, err
}

func TestDecodeJSONValid(t *testing.T) {
	p, err := decode(t, `{"name":"a","count":2}`, "application/json; charset=utf-8", 1024)
	if err != nil {
		t.Fatalf("DecodeJSON: %v", err)
	}
	if p.Name != "a" || p.Count != 2 {
		t.Fatalf("got %+v", p)
	}
}

func TestDecodeJSONErrors(t *testing.T) {
	cases := []struct {
		name, body, ct string
		max            int64
		status         int
		code           string
	}{
		{"empty", ``, "application/json", 1024, 400, CodeBadRequest},
		{"syntax", `{"name":`, "application/json", 1024, 400, CodeBadRequest},
		{"bad syntax char", `{"name" "a"}`, "application/json", 1024, 400, CodeBadRequest},
		{"unknown field", `{"nope":1}`, "application/json", 1024, 400, CodeBadRequest},
		{"wrong type", `{"count":"x"}`, "application/json", 1024, 400, CodeBadRequest},
		{"trailing data", `{"name":"a"}{"name":"b"}`, "application/json", 1024, 400, CodeBadRequest},
		{"too large", `{"name":"` + strings.Repeat("x", 100) + `"}`, "application/json", 20, 413, CodePayloadTooLarge},
		{"wrong content type", `{"name":"a"}`, "text/plain", 1024, 415, CodeUnsupportedMedia},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decode(t, tc.body, tc.ct, tc.max)
			de, ok := err.(*DecodeError)
			if !ok {
				t.Fatalf("err = %v (%T), want *DecodeError", err, err)
			}
			if de.Status != tc.status || de.Code != tc.code {
				t.Fatalf("got %d/%s (%s), want %d/%s", de.Status, de.Code, de.Message, tc.status, tc.code)
			}
		})
	}
}

func TestWriteErrorEnvelope(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r = r.WithContext(WithRequestID(r.Context(), "req-123"))
	w := httptest.NewRecorder()

	WriteError(w, r, http.StatusUnprocessableEntity, CodeValidationFailed, "invalid input",
		FieldError{Field: "url", Issue: "must use https"})

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content-type = %q", ct)
	}
	var env struct {
		Error APIError `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Error.Code != CodeValidationFailed || env.Error.RequestID != "req-123" ||
		len(env.Error.Details) != 1 || env.Error.Details[0].Field != "url" {
		t.Fatalf("unexpected envelope: %+v", env.Error)
	}
}
