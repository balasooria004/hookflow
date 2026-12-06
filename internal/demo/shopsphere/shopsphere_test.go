package shopsphere

import (
	"strings"
	"testing"

	"hookflow/internal/eventtype"
)

func types(evs []Event) string {
	var s []string
	for _, e := range evs {
		s = append(s, e.Type)
	}
	return strings.Join(s, ",")
}

func TestOrderEvents(t *testing.T) {
	o := NewOrder()
	if !strings.HasPrefix(o.ID, "ORD-") || len(o.Items) == 0 || o.Total <= 0 {
		t.Fatalf("order = %+v", o)
	}
	ok := OrderEvents(o, true)
	if got := types(ok); got != "order.created,payment.completed,order.confirmed,inventory.reserved,shipment.requested" {
		t.Fatalf("successful order events = %s", got)
	}
	failed := OrderEvents(o, false)
	if got := types(failed); got != "order.created,payment.failed,order.cancelled" {
		t.Fatalf("declined order events = %s", got)
	}
	keys := map[string]bool{}
	for _, e := range append(ok, failed[1:]...) {
		if !eventtype.ValidType(e.Type) {
			t.Errorf("invalid event type %q", e.Type)
		}
		if keys[e.IdempotencyKey] {
			t.Errorf("duplicate idempotency key %q", e.IdempotencyKey)
		}
		keys[e.IdempotencyKey] = true
		if e.Data["order_id"] != o.ID {
			t.Errorf("%s: order_id = %v", e.Type, e.Data["order_id"])
		}
	}
	// Building the same order's events again yields the same idempotency
	// keys, which is what makes re-sending safe.
	if OrderEvents(o, true)[1].IdempotencyKey != ok[1].IdempotencyKey {
		t.Fatal("idempotency keys must be deterministic per order and event")
	}
}
