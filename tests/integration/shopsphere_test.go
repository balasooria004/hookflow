//go:build integration

package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hookflow/internal/demo/client"
	demoreceiver "hookflow/internal/demo/receiver"
	"hookflow/internal/demo/shopsphere"
)

// TestShopSphereIntegration runs the demonstration scenario in-process:
// ShopSphere publishes real order events through the HTTP API, and the four
// downstream receivers verify signatures and deduplicate.
func TestShopSphereIntegration(t *testing.T) {
	e := newDeliveryEnv(t)
	apiSrv := httptest.NewServer(e.api)
	t.Cleanup(apiSrv.Close)

	tn := e.tenant(1, 1, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	subs := map[string][]string{
		"payment-analytics":    {"payment.*"},
		"inventory-service":    {"order.confirmed", "inventory.reserved", "order.cancelled"},
		"shipping-provider":    {"shipment.*"},
		"notification-service": {"order.created", "payment.failed", "order.cancelled", "shipment.requested"},
	}
	receivers := map[string]*demoreceiver.Receiver{}
	for name, events := range subs {
		rc := demoreceiver.New(name, logger)
		srv := httptest.NewServer(rc)
		t.Cleanup(srv.Close)
		ep := e.endpoint(tn, srv.URL+"/webhooks", nil, events...)
		rc.SetSecret(ep.Secret)
		receivers[name] = rc
	}
	e.startEngine(engineOpts{})

	ctx := context.Background()
	store := shopsphere.NewStore(client.New(apiSrv.URL+"/api/v1", tn.key))
	var eventIDs []string
	for _, paid := range []bool{true, true, false} {
		_, pub, err := store.PlaceOrder(ctx, paid)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pub {
			if p.Status != http.StatusAccepted {
				t.Fatalf("%s: status %d", p.Type, p.Status)
			}
			eventIDs = append(eventIDs, p.EventID)
		}
	}
	for _, id := range eventIDs {
		e.waitForStatus(id, 15*time.Second, "delivered")
	}

	// 2 paid orders + 1 declined:
	want := map[string]int{
		"payment-analytics":    3, // 2× payment.completed + payment.failed
		"inventory-service":    5, // 2× (order.confirmed + inventory.reserved) + order.cancelled
		"shipping-provider":    2, // 2× shipment.requested
		"notification-service": 7, // 3× order.created + 2× shipment.requested + payment.failed + order.cancelled
	}
	for name, n := range want {
		s := receivers[name].Snapshot()
		if s.Processed != n || s.RejectedSignature != 0 || s.DuplicatesIgnored != 0 {
			t.Errorf("%s: %+v, want %d processed", name, s, n)
		}
	}

	// Inventory fails for a moment: its events are retried and processed once.
	receivers["inventory-service"].SetBehavior(demoreceiver.Behavior{Mode: demoreceiver.ModeError, Until: time.Now().Add(1500 * time.Millisecond)})
	_, pub, err := store.PlaceOrder(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pub {
		e.waitForStatus(p.EventID, 20*time.Second, "delivered")
	}
	inv := receivers["inventory-service"].Snapshot()
	if inv.Processed != 7 || inv.SimulatedFailures == 0 || inv.DuplicatesIgnored != 0 {
		t.Fatalf("inventory after recovery: %+v", inv)
	}

	// ShopSphere re-sends an event: HookFlow returns the original, no new delivery.
	o := shopsphere.NewOrder()
	ev := shopsphere.OrderEvents(o, true)[1]
	first, err := store.Publish(ctx, ev)
	if err != nil {
		t.Fatal(err)
	}
	again, err := store.Publish(ctx, ev)
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != http.StatusAccepted || again.Status != http.StatusOK || again.EventID != first.EventID {
		t.Fatalf("duplicate publish: first %+v again %+v", first, again)
	}
	if n := e.count(`SELECT count(*) FROM deliveries WHERE event_id = $1`, first.EventID); n != 1 {
		t.Fatalf("duplicate publish created %d deliveries", n)
	}
}
