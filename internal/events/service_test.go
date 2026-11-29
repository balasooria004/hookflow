package events

import (
	"bytes"
	"testing"
)

func TestCanonicalObject(t *testing.T) {
	a, err := canonicalObject([]byte(`{ "b": 1, "a": {"y": 2, "x": [3, 1]} }`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := canonicalObject([]byte(`{"a":{"x":[3,1],"y":2},"b":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatalf("key order or whitespace changed the canonical form:\n%s\n%s", a, b)
	}
	if string(a) != `{"a":{"x":[3,1],"y":2},"b":1}` {
		t.Fatalf("canonical = %s", a)
	}
}

func TestCanonicalObjectPreservesNumbers(t *testing.T) {
	got, err := canonicalObject([]byte(`{"amount": 150.10, "big": 12345678901234567890}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"amount":150.10,"big":12345678901234567890}` {
		t.Fatalf("numbers altered: %s", got)
	}
}

func TestCanonicalObjectRejectsNonObjects(t *testing.T) {
	for _, in := range []string{``, `null`, `[]`, `"x"`, `42`, `{"a":`} {
		if _, err := canonicalObject([]byte(in)); err == nil {
			t.Errorf("canonicalObject(%q) succeeded", in)
		}
	}
}

func TestPayloadHashDistinguishesFields(t *testing.T) {
	base := payloadHash("payment.completed", "shopsphere", []byte(`{"a":1}`), []byte(`{}`))
	variants := [][]byte{
		payloadHash("payment.failed", "shopsphere", []byte(`{"a":1}`), []byte(`{}`)),
		payloadHash("payment.completed", "other", []byte(`{"a":1}`), []byte(`{}`)),
		payloadHash("payment.completed", "shopsphere", []byte(`{"a":2}`), []byte(`{}`)),
		payloadHash("payment.completed", "shopsphere", []byte(`{"a":1}`), []byte(`{"m":1}`)),
		// field boundaries are unambiguous
		payloadHash("payment.completedshopsphere", "", []byte(`{"a":1}`), []byte(`{}`)),
	}
	for i, v := range variants {
		if bytes.Equal(base, v) {
			t.Errorf("variant %d collides with base", i)
		}
	}
}
