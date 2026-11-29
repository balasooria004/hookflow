// Package pagination implements opaque keyset (cursor) pagination over
// (created_at, id), which stays fast on large tables unlike OFFSET.
package pagination

import (
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	DefaultLimit = 50
	MaxLimit     = 200
)

// Cursor identifies the last row of the previous page.
type Cursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// Params are the paging inputs of a list query.
type Params struct {
	Limit int
	After *Cursor
}

// Page is the JSON shape of every list response.
type Page[T any] struct {
	Data       []T     `json:"data"`
	NextCursor *string `json:"next_cursor"`
}

// ErrInvalidCursor is returned for cursors that were not produced by Encode.
var ErrInvalidCursor = errors.New("invalid cursor")

// Encode returns an opaque cursor string.
func Encode(c Cursor) string {
	raw := c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// Decode parses a cursor produced by Encode. An empty string yields nil.
func Decode(s string) (*Cursor, error) {
	if s == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, ErrInvalidCursor
	}
	ts, id, ok := strings.Cut(string(raw), "|")
	if !ok {
		return nil, ErrInvalidCursor
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return nil, ErrInvalidCursor
	}
	u, err := uuid.Parse(id)
	if err != nil {
		return nil, ErrInvalidCursor
	}
	return &Cursor{CreatedAt: t, ID: u}, nil
}

// Build trims a result fetched with Limit+1 rows to Limit and computes the
// next cursor. key extracts the cursor of an item.
func Build[T any](items []T, limit int, key func(T) Cursor) Page[T] {
	if items == nil {
		items = []T{}
	}
	page := Page[T]{Data: items}
	if len(items) > limit {
		page.Data = items[:limit]
		next := Encode(key(items[limit-1]))
		page.NextCursor = &next
	}
	return page
}
