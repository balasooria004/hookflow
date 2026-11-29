// Package redisx constructs the Redis client. Redis is used as a transport and
// coordination aid only; PostgreSQL remains the source of truth.
package redisx

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"

	"hookflow/internal/config"
)

// NewClient builds a Redis client. It does not block on connectivity: Redis is
// a non-critical dependency and the client reconnects on its own, so a Redis
// outage degrades the service instead of preventing startup.
func NewClient(cfg config.RedisConfig) (*redis.Client, error) {
	opts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		// Do not wrap err: it may echo the URL including credentials.
		return nil, errors.New("parse REDIS_URL: invalid URL")
	}
	opts.DialTimeout = cfg.DialTimeout
	opts.ReadTimeout = cfg.ReadTimeout
	opts.WriteTimeout = cfg.WriteTimeout
	opts.PoolSize = cfg.PoolSize
	return redis.NewClient(opts), nil
}

// Ping returns a health-check function for the client.
func Ping(c *redis.Client) func(context.Context) error {
	return func(ctx context.Context) error {
		return c.Ping(ctx).Err()
	}
}
