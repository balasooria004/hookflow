package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestLocalBucket(t *testing.T) {
	l := &localBuckets{m: map[string]*localBucket{}}
	now := time.Unix(1000, 0)
	for i := 0; i < 5; i++ {
		if !l.allow("ep", 5, now).Allowed {
			t.Fatalf("token %d of the initial burst refused", i+1)
		}
	}
	d := l.allow("ep", 5, now)
	if d.Allowed || d.RetryAfter <= 0 || d.RetryAfter > 200*time.Millisecond {
		t.Fatalf("6th call = %+v, want refused with ~200ms wait", d)
	}
	if !l.allow("ep", 5, now.Add(200*time.Millisecond)).Allowed {
		t.Fatal("token not refilled after 1/rate seconds")
	}
	if !l.allow("other", 5, now).Allowed {
		t.Fatal("buckets must be independent")
	}
}

func TestTokenBucketFallsBackWhenRedisIsDown(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
	defer rdb.Close()
	b := NewTokenBucket(rdb, "test:")
	d := b.Allow(context.Background(), "ep", 1)
	if !d.Allowed || !d.Degraded {
		t.Fatalf("first call = %+v, want allowed by the local fallback", d)
	}
	if d := b.Allow(context.Background(), "ep", 1); d.Allowed || !d.Degraded {
		t.Fatalf("second call = %+v, want refused by the local fallback", d)
	}
	if d := b.Allow(context.Background(), "ep", 0); !d.Allowed {
		t.Fatal("rate 0 means unlimited")
	}
}

func TestFixedWindowFailsOpen(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
	defer rdb.Close()
	f := NewFixedWindow(rdb, "test:")
	d, err := f.Hit(context.Background(), "k", 1, time.Minute)
	if err == nil || !d.Allowed || !d.Degraded {
		t.Fatalf("Hit = %+v, %v; want fail-open with error", d, err)
	}
}
