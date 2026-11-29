package pagination

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCursorRoundTrip(t *testing.T) {
	c := Cursor{CreatedAt: time.Date(2026, 11, 22, 10, 30, 0, 123456000, time.UTC), ID: uuid.New()}
	got, err := Decode(Encode(c))
	if err != nil {
		t.Fatal(err)
	}
	if !got.CreatedAt.Equal(c.CreatedAt) || got.ID != c.ID {
		t.Fatalf("got %+v, want %+v", got, c)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for _, s := range []string{"!!!", "bm9waXBl", Encode(Cursor{})[:5]} {
		if _, err := Decode(s); err == nil {
			t.Errorf("Decode(%q) succeeded", s)
		}
	}
	if c, err := Decode(""); c != nil || err != nil {
		t.Fatalf("empty cursor: %v %v", c, err)
	}
}

func TestBuild(t *testing.T) {
	type item struct{ id uuid.UUID }
	items := []item{{uuid.New()}, {uuid.New()}, {uuid.New()}}
	key := func(i item) Cursor { return Cursor{ID: i.id} }

	p := Build(items, 2, key)
	if len(p.Data) != 2 || p.NextCursor == nil {
		t.Fatalf("expected 2 items and a cursor, got %d %v", len(p.Data), p.NextCursor)
	}
	c, _ := Decode(*p.NextCursor)
	if c.ID != items[1].id {
		t.Fatal("cursor must point at the last returned item")
	}
	if p := Build(items, 3, key); p.NextCursor != nil {
		t.Fatal("no cursor expected on the last page")
	}
	if p := Build[item](nil, 3, key); p.Data == nil {
		t.Fatal("empty page must serialize as [] not null")
	}
}
