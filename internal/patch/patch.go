// Package patch distinguishes the three states of a JSON PATCH field:
// absent (leave unchanged), null (clear) and a value (set).
package patch

import (
	"bytes"
	"encoding/json"
)

// Field is an optional, nullable JSON field.
type Field[T any] struct {
	Set   bool // the field was present in the request
	Null  bool // the field was explicitly null
	Value T
}

// UnmarshalJSON is only invoked when the key is present.
func (f *Field[T]) UnmarshalJSON(b []byte) error {
	f.Set = true
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		f.Null = true
		return nil
	}
	return json.Unmarshal(b, &f.Value)
}
