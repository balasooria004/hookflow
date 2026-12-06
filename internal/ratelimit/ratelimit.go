// Package ratelimit provides the two limiters HookFlow needs:
//
//   - TokenBucket: per-endpoint delivery rate limits shared by every worker
//     process, implemented as an atomic Lua script in Redis. It uses Redis'
//     clock (TIME) so worker clock skew cannot distort the rate. If Redis is
//     unavailable it falls back to an in-process bucket: the receiver is then
//     protected per worker process (the effective limit is rate × processes)
//     instead of not at all, and delivery keeps flowing.
//   - FixedWindow: counters for abuse protection (login and registration
//     attempts). It fails open when Redis is unavailable: authentication keeps
//     working, bcrypt still makes each guess expensive, and the outage is
//     logged and visible in metrics.
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketScript refills tokens continuously at `rate` per second up to
// `capacity` (= rate, i.e. a one-second burst) and takes one token.
// Returns {allowed (0/1), wait_ms until a token is available}.
var tokenBucketScript = redis.NewScript(`
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * rate / 1000)
local allowed = 0
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  wait = math.ceil((1 - tokens) * 1000 / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity * 1000 / rate) + 1000)
return {allowed, wait}
`)

// Decision is the result of a rate-limit check.
type Decision struct {
	Allowed bool
	// RetryAfter is how long until the call would be allowed (0 if allowed).
	RetryAfter time.Duration
	// Degraded is true when Redis was unavailable and a fallback decided.
	Degraded bool
}

// TokenBucket is a distributed token-bucket limiter.
type TokenBucket struct {
	rdb    *redis.Client
	prefix string
	local  *localBuckets
}

// NewTokenBucket returns a TokenBucket storing state under keys with prefix.
func NewTokenBucket(rdb *redis.Client, prefix string) *TokenBucket {
	return &TokenBucket{rdb: rdb, prefix: prefix, local: &localBuckets{m: map[string]*localBucket{}}}
}

// Allow takes one token from the bucket identified by key, refilled at
// ratePerSecond. Errors from Redis are not returned: the in-process fallback
// decides and Decision.Degraded is set.
func (b *TokenBucket) Allow(ctx context.Context, key string, ratePerSecond int) Decision {
	if ratePerSecond <= 0 {
		return Decision{Allowed: true}
	}
	res, err := tokenBucketScript.Run(ctx, b.rdb, []string{b.prefix + key}, ratePerSecond, ratePerSecond).Int64Slice()
	if err != nil || len(res) != 2 {
		d := b.local.allow(key, ratePerSecond, time.Now())
		d.Degraded = true
		return d
	}
	return Decision{Allowed: res[0] == 1, RetryAfter: time.Duration(res[1]) * time.Millisecond}
}

type localBucket struct {
	tokens float64
	last   time.Time
}

type localBuckets struct {
	mu sync.Mutex
	m  map[string]*localBucket
}

func (l *localBuckets) allow(key string, rate int, now time.Time) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.m[key]
	if !ok {
		b = &localBucket{tokens: float64(rate), last: now}
		l.m[key] = b
	}
	b.tokens = math.Min(float64(rate), b.tokens+now.Sub(b.last).Seconds()*float64(rate))
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return Decision{Allowed: true}
	}
	wait := time.Duration(math.Ceil((1 - b.tokens) / float64(rate) * float64(time.Second)))
	return Decision{RetryAfter: wait}
}

// fixedWindowScript increments a counter and starts its window on first use.
// Returns {count, ttl_ms}.
var fixedWindowScript = redis.NewScript(`
local c = redis.call('INCR', KEYS[1])
if c == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return {c, redis.call('PTTL', KEYS[1])}
`)

// FixedWindow counts events per key in fixed windows.
type FixedWindow struct {
	rdb    *redis.Client
	prefix string
}

// NewFixedWindow returns a FixedWindow storing counters under prefix.
func NewFixedWindow(rdb *redis.Client, prefix string) *FixedWindow {
	return &FixedWindow{rdb: rdb, prefix: prefix}
}

// Hit counts one event and reports whether the count is within limit.
// err is non-nil only when Redis failed; the decision then allows (fail open).
func (f *FixedWindow) Hit(ctx context.Context, key string, limit int, window time.Duration) (Decision, error) {
	res, err := fixedWindowScript.Run(ctx, f.rdb, []string{f.prefix + key}, window.Milliseconds()).Int64Slice()
	if err != nil || len(res) != 2 {
		return Decision{Allowed: true, Degraded: true}, err
	}
	if res[0] > int64(limit) {
		return Decision{RetryAfter: ttl(res[1])}, nil
	}
	return Decision{Allowed: true}, nil
}

// Exceeded reports whether key has already reached limit, without counting.
func (f *FixedWindow) Exceeded(ctx context.Context, key string, limit int) (Decision, error) {
	pipe := f.rdb.Pipeline()
	get := pipe.Get(ctx, f.prefix+key)
	pttl := pipe.PTTL(ctx, f.prefix+key)
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return Decision{Allowed: true, Degraded: true}, err
	}
	n, err := get.Int()
	if err != nil { // redis.Nil: no counter yet
		return Decision{Allowed: true}, nil
	}
	if n >= limit {
		return Decision{RetryAfter: max(pttl.Val(), time.Second)}, nil
	}
	return Decision{Allowed: true}, nil
}

// Reset clears a counter (e.g. after a successful login).
func (f *FixedWindow) Reset(ctx context.Context, key string) error {
	return f.rdb.Del(ctx, f.prefix+key).Err()
}

func ttl(ms int64) time.Duration {
	if ms <= 0 {
		return time.Second
	}
	return time.Duration(ms) * time.Millisecond
}
