// Command shopsphere simulates the ShopSphere store: it places orders and
// publishes their business events to HookFlow.
//
//	shopsphere -api http://localhost:8080/api/v1 -key hf_... -orders 5 -interval 1s -decline-rate 0.2
//
// The API key needs the events:write scope. HOOKFLOW_API and HOOKFLOW_API_KEY
// can be used instead of the flags.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"time"

	"hookflow/internal/demo/client"
	"hookflow/internal/demo/shopsphere"
)

func main() {
	api := flag.String("api", envOr("HOOKFLOW_API", "http://localhost:8080/api/v1"), "HookFlow API base URL")
	key := flag.String("key", os.Getenv("HOOKFLOW_API_KEY"), "HookFlow API key with events:write")
	orders := flag.Int("orders", 3, "number of orders to place")
	interval := flag.Duration("interval", time.Second, "pause between orders")
	declineRate := flag.Float64("decline-rate", 0.2, "probability that a card is declined")
	flag.Parse()
	if *key == "" {
		fmt.Fprintln(os.Stderr, "an API key is required (-key or HOOKFLOW_API_KEY)")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	store := shopsphere.NewStore(client.New(*api, *key))
	for i := 0; i < *orders && ctx.Err() == nil; i++ {
		paid := rand.Float64() >= *declineRate
		o, published, err := store.PlaceOrder(ctx, paid)
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		outcome := "paid"
		if !paid {
			outcome = "card declined"
		}
		fmt.Printf("%s  %-12s $%7.2f  %s\n", o.ID, o.Customer, o.Total, outcome)
		for _, p := range published {
			fmt.Printf("    → %-20s event %s  (%d deliveries)\n", p.Type, p.EventID, p.DeliveriesScheduled)
		}
		if i < *orders-1 {
			select {
			case <-ctx.Done():
			case <-time.After(*interval):
			}
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
