package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"hookflow/internal/delivery"
)

// ConsumerConfig configures the stream consumer.
type ConsumerConfig struct {
	Stream   string
	Group    string
	Consumer string // unique per worker process (the worker ID)
	// BatchSize is the number of messages read per XREADGROUP call.
	BatchSize int
	// Block is how long XREADGROUP waits for new messages.
	Block time.Duration
	// ReclaimInterval is how often pending messages of other (dead)
	// consumers are taken over; ReclaimMinIdle is how long a message must
	// have been unacknowledged first. Zero disables reclaiming.
	ReclaimInterval time.Duration
	ReclaimMinIdle  time.Duration
}

// Consumer reads delivery IDs from the stream with a consumer group (each
// message goes to one consumer) and submits them to the worker pool.
type Consumer struct {
	rdb    *redis.Client
	pool   *delivery.Pool
	cfg    ConsumerConfig
	logger *slog.Logger
}

// NewConsumer returns a Consumer.
func NewConsumer(rdb *redis.Client, pool *delivery.Pool, cfg ConsumerConfig, logger *slog.Logger) *Consumer {
	if cfg.Block <= 0 {
		cfg.Block = 2 * time.Second
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10
	}
	return &Consumer{rdb: rdb, pool: pool, cfg: cfg, logger: logger.With("component", "consumer")}
}

// Run consumes until ctx is cancelled. Redis errors are retried with backoff;
// while Redis is unavailable no new work starts, and the relay re-dispatches
// once it is back (Phase 4 adds a direct PostgreSQL fallback).
func (c *Consumer) Run(ctx context.Context) error {
	c.logger.Info("consumer started", "stream", c.cfg.Stream, "group", c.cfg.Group, "consumer", c.cfg.Consumer)
	if c.cfg.ReclaimInterval > 0 {
		done := make(chan struct{})
		go func() { defer close(done); c.reclaimLoop(ctx) }()
		defer func() { <-done }()
	}
	backoff := 200 * time.Millisecond
	groupReady := false
	for ctx.Err() == nil {
		if !groupReady {
			if err := c.ensureGroup(ctx); err != nil {
				c.logger.Warn("cannot create consumer group", "error", err, "retry_in", backoff)
				sleep(ctx, backoff)
				backoff = min(backoff*2, 5*time.Second)
				continue
			}
			groupReady = true
		}

		streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.cfg.Group,
			Consumer: c.cfg.Consumer,
			Streams:  []string{c.cfg.Stream, ">"},
			Count:    int64(c.cfg.BatchSize),
			Block:    c.cfg.Block,
		}).Result()
		switch {
		case errors.Is(err, redis.Nil):
			continue // no messages within Block
		case ctx.Err() != nil:
			continue // loop condition ends the consumer
		case err != nil:
			if strings.HasPrefix(err.Error(), "NOGROUP") {
				// Redis lost the group (e.g. restarted without persistence).
				groupReady = false
			}
			c.logger.Warn("read from stream failed", "error", err, "retry_in", backoff)
			sleep(ctx, backoff)
			backoff = min(backoff*2, 5*time.Second)
			continue
		}
		backoff = 200 * time.Millisecond

		for _, s := range streams {
			for _, msg := range s.Messages {
				if err := c.submit(ctx, msg); err != nil {
					// Shutting down. Unprocessed messages stay pending in the
					// group; the deliveries remain due in PostgreSQL and will
					// be re-dispatched.
					c.logger.Info("consumer stopped")
					return nil
				}
			}
		}
	}
	c.logger.Info("consumer stopped")
	return nil
}

// reclaimLoop recovers messages that a consumer read but never acknowledged
// because it crashed. Such deliveries would also be re-published by the relay
// after RedispatchAfter; reclaiming keeps the group's pending list from
// growing and usually recovers them sooner. Taking over a message whose
// delivery was already handled is harmless: the claim in PostgreSQL rejects it.
func (c *Consumer) reclaimLoop(ctx context.Context) {
	t := time.NewTicker(c.cfg.ReclaimInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n, err := c.ReclaimOnce(ctx); err != nil {
			if ctx.Err() == nil && !strings.HasPrefix(err.Error(), "NOGROUP") {
				c.logger.Warn("reclaim pending messages failed", "error", err)
			}
		} else if n > 0 {
			c.logger.Warn("reclaimed messages from dead consumers", "count", n)
		}
	}
}

// ReclaimOnce takes over messages idle for at least ReclaimMinIdle and
// submits them to the pool. It returns how many were reclaimed.
func (c *Consumer) ReclaimOnce(ctx context.Context) (int, error) {
	start, total := "0-0", 0
	for {
		msgs, next, err := c.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   c.cfg.Stream,
			Group:    c.cfg.Group,
			Consumer: c.cfg.Consumer,
			MinIdle:  c.cfg.ReclaimMinIdle,
			Start:    start,
			Count:    100,
		}).Result()
		if err != nil {
			return total, err
		}
		for _, m := range msgs {
			if err := c.submit(ctx, m); err != nil {
				return total, nil // shutting down
			}
			total++
		}
		if next == "0-0" || next == "0" || len(msgs) == 0 {
			return total, nil
		}
		start = next
	}
}

func (c *Consumer) submit(ctx context.Context, msg redis.XMessage) error {
	raw, _ := msg.Values[MessageField].(string)
	id, err := uuid.Parse(raw)
	if err != nil {
		c.logger.Warn("dropping malformed stream message", "message_id", msg.ID)
		c.ack(msg.ID)
		return nil
	}
	return c.pool.Submit(ctx, delivery.Task{
		DeliveryID: id,
		// Acknowledge after processing, whatever the outcome: PostgreSQL holds
		// the delivery state, so the stream entry is no longer needed.
		Done: func() { c.ack(msg.ID) },
	})
}

func (c *Consumer) ack(messageID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.rdb.XAck(ctx, c.cfg.Stream, c.cfg.Group, messageID).Err(); err != nil {
		c.logger.Warn("ack failed", "message_id", messageID, "error", err)
	}
}

// ensureGroup creates the consumer group (and the stream) if needed. It reads
// from the beginning ("0") so messages published before the group existed
// are not skipped.
func (c *Consumer) ensureGroup(ctx context.Context) error {
	err := c.rdb.XGroupCreateMkStream(ctx, c.cfg.Stream, c.cfg.Group, "0").Err()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
