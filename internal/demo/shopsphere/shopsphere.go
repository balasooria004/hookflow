// Package shopsphere is the demo e-commerce application that publishes its
// business events to HookFlow.
//
// ShopSphere is deliberately thin: it does not deliver anything itself. It
// only tells HookFlow what happened, with an idempotency key per event, and
// relies on HookFlow to reach the payment analytics, inventory, shipping and
// notification services reliably.
//
// Event flow of one order:
//
//	order.created → payment.completed → order.confirmed → inventory.reserved → shipment.requested
//	order.created → payment.failed    → order.cancelled                        (declined card)
package shopsphere

import (
	"context"
	"crypto/rand"
	"fmt"
	mrand "math/rand/v2"
	"net/http"

	"hookflow/internal/demo/client"
)

// Item is a line of an order.
type Item struct {
	SKU      string  `json:"sku"`
	Name     string  `json:"name"`
	Quantity int     `json:"quantity"`
	Price    float64 `json:"unit_price"`
}

// Order is a ShopSphere order.
type Order struct {
	ID       string  `json:"order_id"`
	Customer string  `json:"customer_name"`
	Email    string  `json:"customer_email"`
	Items    []Item  `json:"items"`
	Total    float64 `json:"total"`
	Currency string  `json:"currency"`
}

// Event is one business event to publish.
type Event struct {
	Type           string
	IdempotencyKey string
	Data           map[string]any
}

var (
	customers = []struct{ name, email string }{
		{"Aisha Khan", "aisha@example.com"}, {"Mateo Silva", "mateo@example.com"},
		{"Priya Nair", "priya@example.com"}, {"Lukas Weber", "lukas@example.com"},
		{"Chen Wei", "chen@example.com"},
	}
	catalog = []Item{
		{SKU: "SKU-HEADPHONES", Name: "Wireless headphones", Price: 89},
		{SKU: "SKU-KEYBOARD", Name: "Mechanical keyboard", Price: 61},
		{SKU: "SKU-MOUSE", Name: "Ergonomic mouse", Price: 29},
		{SKU: "SKU-MONITOR", Name: "27\" monitor", Price: 239},
		{SKU: "SKU-CABLE", Name: "USB-C cable", Price: 12},
	}
	carriers = []string{"DHL", "UPS", "FedEx"}
)

// NewOrder creates a random order.
func NewOrder() Order {
	c := customers[mrand.IntN(len(customers))]
	o := Order{ID: "ORD-" + randomHex(3), Customer: c.name, Email: c.email, Currency: "USD"}
	for _, idx := range mrand.Perm(len(catalog))[:1+mrand.IntN(2)] {
		it := catalog[idx]
		it.Quantity = 1 + mrand.IntN(2)
		o.Items = append(o.Items, it)
		o.Total += it.Price * float64(it.Quantity)
	}
	return o
}

// OrderEvents returns the events of an order, in order. With paymentOK
// false the card is declined and the order cancelled.
func OrderEvents(o Order, paymentOK bool) []Event {
	paymentID := "PAY-" + o.ID[4:]
	base := map[string]any{"order_id": o.ID, "customer_email": o.Email}
	with := func(extra map[string]any) map[string]any {
		m := map[string]any{}
		for k, v := range base {
			m[k] = v
		}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}
	ev := func(typ string, data map[string]any) Event {
		return Event{Type: typ, IdempotencyKey: o.ID + ":" + typ, Data: data}
	}
	events := []Event{ev("order.created", with(map[string]any{
		"customer_name": o.Customer, "items": o.Items, "total": o.Total, "currency": o.Currency,
	}))}
	if !paymentOK {
		return append(events,
			ev("payment.failed", with(map[string]any{"payment_id": paymentID, "amount": o.Total, "currency": o.Currency,
				"status": "declined", "reason": "card_declined"})),
			ev("order.cancelled", with(map[string]any{"reason": "payment_failed", "items": o.Items})),
		)
	}
	shipmentID := "SHP-" + o.ID[4:]
	return append(events,
		ev("payment.completed", with(map[string]any{"payment_id": paymentID, "amount": o.Total, "currency": o.Currency,
			"status": "completed", "method": "card"})),
		ev("order.confirmed", with(map[string]any{"total": o.Total, "currency": o.Currency})),
		ev("inventory.reserved", with(map[string]any{"items": o.Items, "warehouse": "WH-EAST-1"})),
		ev("shipment.requested", with(map[string]any{"shipment_id": shipmentID, "carrier": carriers[mrand.IntN(len(carriers))],
			"address": "221B Baker Street, London"})),
	)
}

// Published is the HookFlow response to one published event.
type Published struct {
	Type                string
	EventID             string
	Status              int // 202 new, 200 idempotent replay
	DeliveriesScheduled int
}

// Store publishes ShopSphere events to HookFlow with an API key.
type Store struct {
	api *client.Client
}

// NewStore returns a Store using api (authenticated with an events:write key).
func NewStore(api *client.Client) *Store { return &Store{api: api} }

// Publish sends one event. Re-sending the same Event is safe: HookFlow
// recognizes the idempotency key and returns the original event (200).
func (s *Store) Publish(ctx context.Context, e Event) (Published, error) {
	var res struct {
		ID                  string `json:"id"`
		DeliveriesScheduled int    `json:"deliveries_scheduled"`
	}
	status, err := s.api.Do(ctx, http.MethodPost, "/events", map[string]any{
		"event_type": e.Type, "source": "shopsphere", "idempotency_key": e.IdempotencyKey, "data": e.Data,
	}, &res)
	if err != nil {
		return Published{}, fmt.Errorf("publish %s: %w", e.Type, err)
	}
	return Published{Type: e.Type, EventID: res.ID, Status: status, DeliveriesScheduled: res.DeliveriesScheduled}, nil
}

// PlaceOrder creates an order and publishes its events.
func (s *Store) PlaceOrder(ctx context.Context, paymentOK bool) (Order, []Published, error) {
	o := NewOrder()
	var out []Published
	for _, e := range OrderEvents(o, paymentOK) {
		p, err := s.Publish(ctx, e)
		if err != nil {
			return o, out, err
		}
		out = append(out, p)
	}
	return o, out, nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%X", b)
}
