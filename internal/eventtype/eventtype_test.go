package eventtype

import (
	"reflect"
	"strings"
	"testing"
)

func TestValidType(t *testing.T) {
	for _, s := range []string{"payment.completed", "order.item.added", "a.b", "shipment_v2.created"} {
		if !ValidType(s) {
			t.Errorf("ValidType(%q) = false", s)
		}
	}
	for _, s := range []string{"", "payment", "Payment.Completed", "payment..completed", ".a", "a.", "a.*", "*", "a b.c", strings.Repeat("a.", 70) + "a"} {
		if ValidType(s) {
			t.Errorf("ValidType(%q) = true", s)
		}
	}
}

func TestValidPattern(t *testing.T) {
	for _, s := range []string{"*", "order.*", "order.item.*", "order.created"} {
		if !ValidPattern(s) {
			t.Errorf("ValidPattern(%q) = false", s)
		}
	}
	for _, s := range []string{"", "**", "order*", "order.*.created", "*.created", "order.", "ORDER.*"} {
		if ValidPattern(s) {
			t.Errorf("ValidPattern(%q) = true", s)
		}
	}
}

func TestMatchingPatterns(t *testing.T) {
	got := MatchingPatterns("order.item.added")
	want := []string{"order.item.added", "order.item.*", "order.*", "*"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for _, p := range got {
		if !ValidPattern(p) {
			t.Errorf("generated invalid pattern %q", p)
		}
	}
}
