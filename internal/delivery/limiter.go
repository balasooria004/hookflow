package delivery

import (
	"sync"

	"github.com/google/uuid"
)

// Limiter caps concurrent deliveries per endpoint within this worker process,
// so one slow receiver cannot occupy the whole pool (head-of-line blocking).
// A cluster-wide cap needs shared state (Redis) and is part of Phase 5's rate
// limiting.
type Limiter struct {
	mu       sync.Mutex
	inflight map[uuid.UUID]int
}

// NewLimiter returns an empty Limiter.
func NewLimiter() *Limiter {
	return &Limiter{inflight: make(map[uuid.UUID]int)}
}

// TryAcquire takes a slot for endpoint if fewer than max are in use.
func (l *Limiter) TryAcquire(endpoint uuid.UUID, max int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if max < 1 {
		max = 1
	}
	if l.inflight[endpoint] >= max {
		return false
	}
	l.inflight[endpoint]++
	return true
}

// Release returns a slot. Entries are removed at zero so the map does not grow.
func (l *Limiter) Release(endpoint uuid.UUID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n := l.inflight[endpoint]; n <= 1 {
		delete(l.inflight, endpoint)
	} else {
		l.inflight[endpoint] = n - 1
	}
}

// InFlight reports the number of slots in use for endpoint.
func (l *Limiter) InFlight(endpoint uuid.UUID) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inflight[endpoint]
}
