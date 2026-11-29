package delivery

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Task is one unit of work for the pool. Done is called after processing
// (e.g. to acknowledge the stream message), whatever the outcome.
type Task struct {
	DeliveryID uuid.UUID
	Done       func()
}

// ProcessFunc processes one delivery.
type ProcessFunc func(ctx context.Context, id uuid.UUID) error

// ErrPoolStopped is returned by Submit after Stop.
var ErrPoolStopped = errors.New("worker pool stopped")

// Pool is a fixed-size goroutine worker pool.
//
// Submit blocks until a worker is free, which applies backpressure to the
// stream consumer: messages are not read faster than they can be processed,
// and deliveries are claimed (and their lease clock started) only when a
// worker actually picks them up.
type Pool struct {
	size    int
	handler ProcessFunc
	logger  *slog.Logger
	metrics *Metrics

	tasks      chan Task
	wg         sync.WaitGroup
	workCtx    context.Context
	cancelWork context.CancelFunc
	stopOnce   sync.Once
	mu         sync.RWMutex
	stopped    bool
}

// NewPool returns a pool of size workers. Call Start before Submit.
func NewPool(size int, handler ProcessFunc, m *Metrics, logger *slog.Logger) *Pool {
	ctx, cancel := context.WithCancel(context.Background())
	m.PoolSize.Set(float64(size))
	return &Pool{
		size: size, handler: handler, logger: logger, metrics: m,
		tasks: make(chan Task), workCtx: ctx, cancelWork: cancel,
	}
}

// Start launches the workers.
func (p *Pool) Start() {
	for i := 0; i < p.size; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for t := range p.tasks {
		p.metrics.InFlight.Inc()
		p.run(t)
		p.metrics.InFlight.Dec()
	}
}

func (p *Pool) run(t Task) {
	defer func() {
		if r := recover(); r != nil {
			// A panic in one delivery must not kill the worker. The lease
			// will expire and the delivery will be retried.
			p.logger.Error("panic while processing delivery", "delivery_id", t.DeliveryID, "panic", r)
		}
		if t.Done != nil {
			t.Done()
		}
	}()
	if err := p.handler(p.workCtx, t.DeliveryID); err != nil && !errors.Is(err, context.Canceled) {
		p.logger.Error("delivery processing failed", "delivery_id", t.DeliveryID, "error", err)
	}
}

// Submit hands t to a free worker, blocking until one is available, ctx is
// cancelled, or the pool is stopped.
func (p *Pool) Submit(ctx context.Context, t Task) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.stopped {
		return ErrPoolStopped
	}
	select {
	case p.tasks <- t:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.workCtx.Done():
		return ErrPoolStopped
	}
}

// Stop stops accepting tasks and waits for in-flight deliveries to finish.
// If they do not finish within timeout, their contexts are cancelled (the
// HTTP requests abort and are recorded as failed attempts) and Stop waits for
// the workers to exit.
func (p *Pool) Stop(timeout time.Duration) {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopped = true
		close(p.tasks)
		p.mu.Unlock()

		done := make(chan struct{})
		go func() { p.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(timeout):
			p.logger.Warn("shutdown timeout reached; cancelling in-flight deliveries")
			p.cancelWork()
			<-done
		}
		p.cancelWork()
	})
}
