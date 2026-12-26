// Package spool manages active client connection session concurrency bounds.
// Reconstructed from recovered function names and Python reference's
// src/api/session_pool.py: business_session.
package spool

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/bsfdsagfadg/vertex/internal/config"
)

// SessionPool bounds concurrently active requests via a channel semaphore.
//
// The previous implementation busy-polled a 20ms ticker per waiting caller
// (50 wakeups/second per blocked request, each taking and releasing the
// mutex just to re-check `active < limit`). The semaphore below blocks
// waiters on the channel instead: zero CPU while waiting, and a released
// slot wakes exactly one waiter.
type SessionPool struct {
	mu       sync.Mutex
	sem      chan struct{} // nil when unlimited
	semLimit int

	active atomic.Int64
}

var globalPool = &SessionPool{}

// semaphore returns the channel for the current limit, rebuilding it when
// the configured limit changed between calls. Current occupancy is carried
// onto the new channel (capped at the new limit) so a mid-flight limit
// change cannot over-admit beyond the new bound.
func (p *SessionPool) semaphore(limit int) chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if limit <= 0 {
		p.sem = nil
		p.semLimit = 0
		return nil
	}
	if p.sem != nil && p.semLimit == limit {
		return p.sem
	}
	newSem := make(chan struct{}, limit)
	n := int(p.active.Load())
	if n > limit {
		n = limit
	}
	for i := 0; i < n; i++ {
		newSem <- struct{}{}
	}
	p.sem = newSem
	p.semLimit = limit
	return newSem
}

// Acquire enters the concurrency block. If business_session_concurrency_limit
// is set and all slots are taken, it blocks until a slot is released or the
// context is cancelled.
func Acquire(ctx context.Context) error {
	limit := 0
	if cfg := config.Load(); cfg != nil {
		limit = cfg.BusinessSessionConcurrencyLimit
	}
	sem := globalPool.semaphore(limit)
	if sem == nil {
		// Unlimited mode: no blocking, just count.
		globalPool.active.Add(1)
		return nil
	}
	select {
	case sem <- struct{}{}:
		globalPool.active.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release releases a slot back to the pool.
func Release() {
	globalPool.active.Add(-1)
	globalPool.mu.Lock()
	sem := globalPool.sem
	globalPool.mu.Unlock()
	if sem == nil {
		return
	}
	select {
	case <-sem:
	default:
		// Semaphore was rebuilt mid-flight (limit changed while this
		// request ran); occupancy is already accounted for on the new
		// channel — nothing to give back here.
	}
}

type spoolUnlocker struct{}

func (s spoolUnlocker) Unlock() {
	Release()
}

// Global returns the global pool instance.
func Global() *SessionPool {
	return globalPool
}

// Lock wraps both Acquire and Release into a deferrable context-safe handle.
func Lock(ctx context.Context) (interface{ Unlock() }, error) {
	if err := Acquire(ctx); err != nil {
		return nil, err
	}
	return spoolUnlocker{}, nil
}

// Active returns the count of ongoing concurrent sessions.
func (p *SessionPool) Active() int {
	return int(p.active.Load())
}
