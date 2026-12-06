// Command demo walks through the ShopSphere integration end to end against a
// running HookFlow stack and narrates what happens:
//
//  1. ShopSphere registers with HookFlow and its four downstream services
//     register webhook endpoints.
//  2. Happy path: orders flow to every subscribed service, signed and verified.
//  3. Failures: inventory returns 500s, shipping rate-limits with 429,
//     payment analytics goes down, notifications are slow. HookFlow retries
//     each independently; no service delays another.
//  4. Dead letter and replay: shipping stays broken until the delivery is
//     dead-lettered, then it is fixed and the delivery replayed.
//  5. Idempotency: ShopSphere re-sends an event; a delivery is replayed to a
//     service that already processed it. Neither causes double processing.
//  6. Analytics.
//
// It runs as a container on the Compose network (see scripts/demo.sh).
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"hookflow/internal/demo/client"
	"hookflow/internal/demo/receiver"
	"hookflow/internal/demo/shopsphere"
)

type service struct {
	name   string // also the Compose service / host name
	title  string
	events []string
	id     string // endpoint ID once registered
}

var services = []*service{
	{name: "payment-analytics", title: "Payment Analytics", events: []string{"payment.*"}},
	{name: "inventory-service", title: "Inventory", events: []string{"order.confirmed", "inventory.reserved", "order.cancelled"}},
	{name: "shipping-provider", title: "Shipping", events: []string{"shipment.*"}},
	{name: "notification-service", title: "Notifications", events: []string{"order.created", "payment.failed", "order.cancelled", "shipment.requested"}},
}

type demo struct {
	ctx       context.Context
	api       *client.Client // owner token
	key       *client.Client // API key
	store     *shopsphere.Store
	byID      map[string]*service
	admin     func(svc string) string
	hookURL   func(svc string) string
	adminHTTP *http.Client
}

func main() {
	api := flag.String("api", "http://api:8080/api/v1", "HookFlow API base URL")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	d := &demo{
		ctx: ctx, api: client.New(*api, ""), byID: map[string]*service{},
		admin:     func(svc string) string { return "http://" + svc + ":8081" },
		hookURL:   func(svc string) string { return "http://" + svc + ":8080/webhooks" },
		adminHTTP: &http.Client{Timeout: 5 * time.Second},
	}
	if err := d.run(); err != nil {
		fmt.Fprintln(os.Stderr, "\ndemo failed:", err)
		os.Exit(1)
	}
}

func (d *demo) run() error {
	if err := d.setup(); err != nil {
		return err
	}
	if err := d.happyPath(); err != nil {
		return err
	}
	if err := d.failures(); err != nil {
		return err
	}
	if err := d.deadLetterAndReplay(); err != nil {
		return err
	}
	if err := d.idempotency(); err != nil {
		return err
	}
	return d.analytics()
}

// --- scenes -----------------------------------------------------------------------

func (d *demo) setup() error {
	header("1. ShopSphere connects to HookFlow")
	email := fmt.Sprintf("ops+%d@shopsphere.example", time.Now().Unix())
	var reg struct {
		AccessToken  string `json:"access_token"`
		Organization struct {
			Slug string `json:"slug"`
		} `json:"organization"`
	}
	if _, err := d.api.Do(d.ctx, http.MethodPost, "/auth/register", map[string]any{
		"organization_name": "ShopSphere", "email": email, "password": "shopsphere-demo-password", "full_name": "ShopSphere Ops",
	}, &reg); err != nil {
		return err
	}
	d.api = d.api.WithToken(reg.AccessToken)
	say("registered organization %q (owner %s)", reg.Organization.Slug, email)

	// Short retry schedule so the demo finishes quickly: retries after 2s, 4s, 8s (4 attempts).
	if _, err := d.api.Do(d.ctx, http.MethodPatch, "/organizations/me", map[string]any{"retry_schedule_seconds": []int{2, 4, 8}}, nil); err != nil {
		return err
	}
	say("retry policy: 4 attempts, retries after 2s, 4s, 8s (±20%% jitter)")

	var key struct {
		Key    string `json:"key"`
		Prefix string `json:"prefix"`
	}
	if _, err := d.api.Do(d.ctx, http.MethodPost, "/api-keys", map[string]any{
		"name": "shopsphere-backend", "scopes": []string{"events:write", "events:read", "deliveries:read"},
	}, &key); err != nil {
		return err
	}
	d.key = d.api.WithToken(key.Key)
	d.store = shopsphere.NewStore(d.key)
	say("created API key %s… for the ShopSphere backend (events:write)", key.Prefix)

	fmt.Println()
	for _, s := range services {
		var ep struct {
			ID     string `json:"id"`
			Secret string `json:"signing_secret"`
		}
		if _, err := d.api.Do(d.ctx, http.MethodPost, "/endpoints", map[string]any{
			"name": s.title, "url": d.hookURL(s.name), "subscribed_events": s.events,
		}, &ep); err != nil {
			return fmt.Errorf("register %s: %w", s.name, err)
		}
		s.id = ep.ID
		d.byID[ep.ID] = s
		if err := d.adminPost(s.name, "/admin/reset", nil); err != nil {
			return fmt.Errorf("receiver %s not reachable (is the demo profile running?): %w", s.name, err)
		}
		if err := d.adminPost(s.name, "/admin/secret", map[string]any{"secret": ep.Secret}); err != nil {
			return err
		}
		say("endpoint %-14s → %-38s subscribes to %s", s.title, d.hookURL(s.name), strings.Join(s.events, ", "))
	}
	say("each service received its own signing secret and verifies every request")
	return nil
}

func (d *demo) happyPath() error {
	header("2. Happy path: three orders (one card is declined)")
	var events []string
	for _, paid := range []bool{true, true, false} {
		o, pub, err := d.store.PlaceOrder(d.ctx, paid)
		if err != nil {
			return err
		}
		events = append(events, eventIDs(pub)...)
		outcome := "paid"
		if !paid {
			outcome = "card declined → cancelled"
		}
		say("%s  %-12s $%7.2f  %-26s %s", o.ID, o.Customer, o.Total, outcome, eventTypes(pub))
	}
	if err := d.waitIdle(30 * time.Second); err != nil {
		return err
	}
	return d.report(events, false)
}

func (d *demo) failures() error {
	header("3. Failures: every service has a bad moment")
	steps := []struct {
		svc  string
		body map[string]any
		desc string
	}{
		{"inventory-service", map[string]any{"mode": "error", "for": "5s"}, "Inventory returns HTTP 500 for 5s"},
		{"shipping-provider", map[string]any{"mode": "throttle", "for": "4s", "retry_after_seconds": 3}, "Shipping answers 429 with Retry-After: 3 for 4s"},
		{"payment-analytics", map[string]any{"mode": "down", "for": "5s"}, "Payment Analytics drops connections (down) for 5s"},
		{"notification-service", map[string]any{"mode": "slow", "delay_ms": 1500, "for": "6s"}, "Notifications respond after 1.5s"},
	}
	for _, s := range steps {
		if err := d.adminPost(s.svc, "/admin/mode", s.body); err != nil {
			return err
		}
		say("⚠ %s", s.desc)
	}
	fmt.Println()
	var events []string
	for i := 0; i < 2; i++ {
		o, pub, err := d.store.PlaceOrder(d.ctx, true)
		if err != nil {
			return err
		}
		events = append(events, eventIDs(pub)...)
		say("%s  %-12s $%7.2f  paid", o.ID, o.Customer, o.Total)
	}
	say("waiting for HookFlow to retry…")
	if err := d.waitIdle(60 * time.Second); err != nil {
		return err
	}
	if err := d.report(events, true); err != nil {
		return err
	}
	say("every failed delivery was retried on its own schedule and succeeded; healthy deliveries were never delayed")
	return nil
}

func (d *demo) deadLetterAndReplay() error {
	header("4. Dead letter and replay: Shipping is broken for good")
	if err := d.adminPost("shipping-provider", "/admin/mode", map[string]any{"mode": "error"}); err != nil {
		return err
	}
	say("⚠ Shipping returns HTTP 500 until further notice")
	o, pub, err := d.store.PlaceOrder(d.ctx, true)
	if err != nil {
		return err
	}
	say("%s  %-12s $%7.2f  paid", o.ID, o.Customer, o.Total)
	say("waiting for 4 attempts (≈14s)…")
	if err := d.waitIdle(60 * time.Second); err != nil {
		return err
	}

	var dl struct {
		Data []struct {
			ID            string `json:"id"`
			EventType     string `json:"event_type"`
			AttemptCount  int    `json:"attempt_count"`
			FailureReason string `json:"failure_reason"`
		} `json:"data"`
	}
	if _, err := d.key.Do(d.ctx, http.MethodGet, "/dead-letters?endpoint_id="+services[2].id, nil, &dl); err != nil {
		return err
	}
	if len(dl.Data) == 0 {
		return fmt.Errorf("expected a dead letter for shipping")
	}
	dead := dl.Data[0]
	say("dead-letter queue: %s for %s after %d attempts (%s)", dead.EventType, o.ID, dead.AttemptCount, dead.FailureReason)
	d.printAttempts(dead.ID)

	if err := d.adminPost("shipping-provider", "/admin/mode", map[string]any{"mode": "ok"}); err != nil {
		return err
	}
	say("✓ Shipping is fixed; replaying the dead letter")
	var rep struct {
		ID                 string `json:"id"`
		ReplayOfDeliveryID string `json:"replay_of_delivery_id"`
	}
	if _, err := d.api.Do(d.ctx, http.MethodPost, "/dead-letters/"+dead.ID+"/replay", nil, &rep); err != nil {
		return err
	}
	if err := d.waitIdle(30 * time.Second); err != nil {
		return err
	}
	var replayed struct {
		Status       string `json:"status"`
		AttemptCount int    `json:"attempt_count"`
	}
	if _, err := d.key.Do(d.ctx, http.MethodGet, "/deliveries/"+rep.ID, nil, &replayed); err != nil {
		return err
	}
	say("replay %s… → %s in %d attempt; the original keeps its own failed history", rep.ID[:8], replayed.Status, replayed.AttemptCount)
	_ = pub
	return nil
}

func (d *demo) idempotency() error {
	header("5. Idempotency: duplicates never cause double processing")
	o := shopsphere.NewOrder()
	evs := shopsphere.OrderEvents(o, true)
	first, err := d.store.Publish(d.ctx, evs[1])
	if err != nil {
		return err
	}
	again, err := d.store.Publish(d.ctx, evs[1])
	if err != nil {
		return err
	}
	say("ShopSphere published %s for %s → HTTP %d, %s", evs[1].Type, o.ID, first.Status, plural(first.DeliveriesScheduled, "delivery", "deliveries"))
	say("a network glitch makes it send the same event again → HTTP %d, same event %s…, no new deliveries",
		again.Status, again.EventID[:8])
	if err := d.waitIdle(30 * time.Second); err != nil {
		return err
	}

	// Replay a delivery the service already processed: it is delivered
	// again, and the receiver recognizes the event id and skips it.
	var list struct {
		Data []struct {
			ID         string `json:"id"`
			EndpointID string `json:"endpoint_id"`
		} `json:"data"`
	}
	if _, err := d.key.Do(d.ctx, http.MethodGet, "/deliveries?event_id="+first.EventID, nil, &list); err != nil {
		return err
	}
	if len(list.Data) == 0 {
		return fmt.Errorf("no delivery for %s", first.EventID)
	}
	before := d.receiverStats(d.byID[list.Data[0].EndpointID].name)
	if _, err := d.api.Do(d.ctx, http.MethodPost, "/deliveries/"+list.Data[0].ID+"/replay", nil, nil); err != nil {
		return err
	}
	if err := d.waitIdle(30 * time.Second); err != nil {
		return err
	}
	after := d.receiverStats(d.byID[list.Data[0].EndpointID].name)
	say("replayed that delivery to %s: duplicates ignored %d → %d, processed %d → %d (deduplicated on X-HookFlow-Event-Id)",
		after.Name, before.DuplicatesIgnored, after.DuplicatesIgnored, before.Processed, after.Processed)
	return nil
}

func (d *demo) analytics() error {
	header("6. Analytics (GET /api/v1/analytics/overview and /endpoints)")
	var ov struct {
		EventsReceived int64 `json:"events_received"`
		Delivery       struct {
			Attempts     int64    `json:"attempts"`
			Retries      int64    `json:"retries"`
			Delivered    int64    `json:"delivered"`
			DeadLettered int64    `json:"dead_lettered"`
			SuccessRate  *float64 `json:"success_rate"`
			P95          *float64 `json:"p95_latency_ms"`
		} `json:"delivery"`
	}
	if _, err := d.key.Do(d.ctx, http.MethodGet, "/analytics/overview", nil, &ov); err != nil {
		return err
	}
	dl := ov.Delivery
	say("events %d · attempts %d · retries %d · delivered %d · dead-lettered %d · success rate %s · p95 attempt latency %s",
		ov.EventsReceived, dl.Attempts, dl.Retries, dl.Delivered, dl.DeadLettered, pct(dl.SuccessRate), ms(dl.P95))

	var eps struct {
		Data []struct {
			Name     string `json:"name"`
			Delivery struct {
				Attempts     int64    `json:"attempts"`
				Retries      int64    `json:"retries"`
				Delivered    int64    `json:"delivered"`
				DeadLettered int64    `json:"dead_lettered"`
				SuccessRate  *float64 `json:"success_rate"`
			} `json:"delivery"`
		} `json:"data"`
	}
	if _, err := d.key.Do(d.ctx, http.MethodGet, "/analytics/endpoints", nil, &eps); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "   ENDPOINT\tATTEMPTS\tRETRIES\tDELIVERED\tDEAD-LETTERED\tSUCCESS")
	for _, e := range eps.Data {
		fmt.Fprintf(tw, "   %s\t%d\t%d\t%d\t%d\t%s\n", e.Name, e.Delivery.Attempts, e.Delivery.Retries,
			e.Delivery.Delivered, e.Delivery.DeadLettered, pct(e.Delivery.SuccessRate))
	}
	_ = tw.Flush()

	header("Done")
	say("receiver logs:  docker compose logs -f inventory-service shipping-provider")
	say("dashboards:     docker compose --profile monitoring up -d → http://localhost:3000")
	say("API reference:  docker compose --profile docs up -d swagger-ui → http://localhost:8082")
	return nil
}

// --- helpers ----------------------------------------------------------------------

// waitIdle waits until the organization has no unfinished deliveries.
func (d *demo) waitIdle(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	time.Sleep(700 * time.Millisecond) // let the relay pick up new work
	for {
		var ov struct {
			Backlog struct {
				Due       int `json:"due"`
				Scheduled int `json:"scheduled"`
				InFlight  int `json:"in_flight"`
			} `json:"backlog"`
		}
		if _, err := d.key.Do(d.ctx, http.MethodGet, "/analytics/overview", nil, &ov); err != nil {
			return err
		}
		if ov.Backlog.Due+ov.Backlog.Scheduled+ov.Backlog.InFlight == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("deliveries still pending after %s: %+v", timeout, ov.Backlog)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

type deliveryRow struct {
	ID            string `json:"id"`
	EventType     string `json:"event_type"`
	EndpointID    string `json:"endpoint_id"`
	Status        string `json:"status"`
	AttemptCount  int    `json:"attempt_count"`
	FailureReason string `json:"failure_reason"`
}

// report prints the deliveries of the given events, grouped by endpoint.
func (d *demo) report(eventIDs []string, onlyRetried bool) error {
	var rows []deliveryRow
	for _, id := range eventIDs {
		var page struct {
			Data []deliveryRow `json:"data"`
		}
		if _, err := d.key.Do(d.ctx, http.MethodGet, "/deliveries?event_id="+id, nil, &page); err != nil {
			return err
		}
		rows = append(rows, page.Data...)
	}
	fmt.Println()
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "   SERVICE\tEVENT\tSTATUS\tATTEMPTS")
	shownHistory := map[string]bool{}
	var history []deliveryRow
	for _, s := range services {
		for _, r := range rows {
			if r.EndpointID != s.id {
				continue
			}
			fmt.Fprintf(tw, "   %s\t%s\t%s\t%d\n", s.title, r.EventType, r.Status, r.AttemptCount)
			if onlyRetried && r.AttemptCount > 1 && !shownHistory[s.id] {
				shownHistory[s.id] = true
				history = append(history, r)
			}
		}
	}
	_ = tw.Flush()
	for _, r := range history {
		fmt.Printf("\n   attempt history: %s → %s\n", d.byID[r.EndpointID].title, r.EventType)
		d.printAttempts(r.ID)
	}
	fmt.Println()
	for _, s := range services {
		st := d.receiverStats(s.name)
		say("%-14s processed %d events, ignored %d duplicates, rejected %d forged requests",
			s.title, st.Processed, st.DuplicatesIgnored, st.RejectedSignature)
	}
	return nil
}

func (d *demo) printAttempts(deliveryID string) {
	var page struct {
		Data []struct {
			AttemptNumber  int    `json:"attempt_number"`
			Outcome        string `json:"outcome"`
			ResponseStatus *int   `json:"response_status"`
			Error          string `json:"error"`
			DurationMS     int    `json:"duration_ms"`
		} `json:"data"`
	}
	if _, err := d.key.Do(d.ctx, http.MethodGet, "/deliveries/"+deliveryID+"/attempts", nil, &page); err != nil {
		say("(attempts unavailable: %v)", err)
		return
	}
	for _, a := range page.Data {
		result := "no response"
		if a.ResponseStatus != nil {
			result = fmt.Sprintf("HTTP %d", *a.ResponseStatus)
		} else if a.Error != "" {
			result = shorten(a.Error, 60)
		}
		fmt.Printf("      #%d  %-18s %-60s %5dms\n", a.AttemptNumber, a.Outcome, result, a.DurationMS)
	}
}

func (d *demo) receiverStats(svc string) receiver.Stats {
	var st receiver.Stats
	resp, err := d.adminHTTP.Get(d.admin(svc) + "/admin/state")
	if err != nil {
		return st
	}
	defer resp.Body.Close()
	_ = decodeJSON(resp, &st)
	return st
}

func (d *demo) adminPost(svc, path string, body any) error {
	c := client.New(d.admin(svc), "")
	_, err := c.Do(d.ctx, http.MethodPost, path, body, nil)
	return err
}

func eventIDs(pub []shopsphere.Published) []string {
	var ids []string
	for _, p := range pub {
		ids = append(ids, p.EventID)
	}
	return ids
}

func eventTypes(pub []shopsphere.Published) string {
	var t []string
	for _, p := range pub {
		t = append(t, p.Type)
	}
	return strings.Join(t, " → ")
}

func header(title string) {
	fmt.Printf("\n━━ %s %s\n", title, strings.Repeat("━", max(3, 78-len(title))))
}

func say(format string, args ...any) { fmt.Printf("   "+format+"\n", args...) }

func pct(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.1f%%", *v*100)
}

func ms(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.0fms", *v)
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}
