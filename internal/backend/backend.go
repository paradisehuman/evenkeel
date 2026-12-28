// Package backend tracks the upstream servers and which of them may receive
// traffic right now.
package backend

import (
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Backend is one upstream server. Its load counters are updated on every
// request; its health is owned by the Pool.
type Backend struct {
	URL    *url.URL
	Name   string // host:port, used in logs and metrics
	Weight int

	inflight atomic.Int64
	failures atomic.Int64 // consecutive failures seen on live traffic

	// Guarded by Pool.mu.
	healthy    bool
	ejected    bool
	ejections  int // recent ejections, which lengthen the next one
	ejectedEnd time.Time
	timer      *time.Timer
}

// New returns a backend that stays out of rotation until a health check passes.
func New(u *url.URL, weight int) *Backend {
	return &Backend{URL: u, Name: u.Host, Weight: weight}
}

// Inflight is the number of requests currently being served.
func (b *Backend) Inflight() int64 { return b.inflight.Load() }

// Acquire records the start of a request. Every call needs one Release.
func (b *Backend) Acquire() { b.inflight.Add(1) }

// Release records the end of a request.
func (b *Backend) Release() { b.inflight.Add(-1) }

// EjectionPolicy says when live traffic failures take a backend out.
type EjectionPolicy struct {
	ConsecutiveFailures int // zero disables ejection
	BaseDuration        time.Duration
	MaxDuration         time.Duration
}

// Event describes a change in a backend's state.
type Event struct {
	Backend *Backend
	Kind    EventKind
	For     time.Duration // how long, for Ejected
}

// EventKind names a state change.
type EventKind string

// The state changes a Pool reports.
const (
	Healthy   EventKind = "healthy"
	Unhealthy EventKind = "unhealthy"
	Ejected   EventKind = "ejected"
	Restored  EventKind = "restored"
)

// Pool is the set of backends. Requests read the available ones from an
// immutable snapshot without locking; state changes, which are rare, take the
// lock and publish a new snapshot.
type Pool struct {
	policy  EjectionPolicy
	onEvent func(Event)
	all     []*Backend

	mu        sync.Mutex
	available atomic.Pointer[[]*Backend]
}

// NewPool builds a pool. onEvent may be nil; it is called without the lock held.
func NewPool(backends []*Backend, policy EjectionPolicy, onEvent func(Event)) *Pool {
	if onEvent == nil {
		onEvent = func(Event) {}
	}
	p := &Pool{policy: policy, onEvent: onEvent, all: slices.Clone(backends)}
	p.available.Store(&[]*Backend{})
	return p
}

// All returns every configured backend. Callers must not modify the slice.
func (p *Pool) All() []*Backend { return p.all }

// Available returns the backends in rotation. Callers must not modify the slice.
func (p *Pool) Available() []*Backend { return *p.available.Load() }

// SetHealthy records the verdict of the active health checks.
func (p *Pool) SetHealthy(b *Backend, healthy bool) {
	p.mu.Lock()
	if b.healthy == healthy {
		p.mu.Unlock()
		return
	}
	b.healthy = healthy
	kind := Unhealthy
	if healthy {
		// It just passed several checks in a row. That is newer evidence than
		// whatever got it ejected, so it starts with a clean record.
		kind = Healthy
		p.clearEjection(b)
		b.ejections = 0
		b.failures.Store(0)
	}
	p.publish()
	p.mu.Unlock()
	p.onEvent(Event{Backend: b, Kind: kind})
}

// ReportSuccess records that b answered a live request.
func (p *Pool) ReportSuccess(b *Backend) {
	// Load first: storing on every request would bounce the cache line
	// between cores for a value that is nearly always zero already.
	if b.failures.Load() != 0 {
		b.failures.Store(0)
	}
}

// ReportFailure records that b failed a live request, and ejects it if that
// was one too many in a row.
func (p *Pool) ReportFailure(b *Backend) {
	if p.policy.ConsecutiveFailures == 0 {
		return
	}
	if b.failures.Add(1) < int64(p.policy.ConsecutiveFailures) {
		return
	}

	p.mu.Lock()
	if !p.mayEject(b) {
		p.mu.Unlock()
		return
	}
	// Stop counting old ejections once the backend has behaved for a while.
	if !b.ejectedEnd.IsZero() && time.Since(b.ejectedEnd) > p.policy.MaxDuration {
		b.ejections = 0
	}
	d := p.policy.MaxDuration
	if b.ejections < 20 { // a bigger shift could overflow
		d = min(d, p.policy.BaseDuration<<b.ejections)
	}
	b.ejections++
	b.ejected = true
	b.ejectedEnd = time.Now().Add(d)
	b.failures.Store(0)
	var timer *time.Timer
	timer = time.AfterFunc(d, func() { p.restore(b, &timer) })
	b.timer = timer
	p.publish()
	p.mu.Unlock()
	p.onEvent(Event{Backend: b, Kind: Ejected, For: d})
}

// mayEject keeps passive ejection from doing more harm than good: failures on
// live traffic are weaker evidence than health checks, and a bug that every
// backend shares must not empty the pool. At most half the backends can be
// ejected, and never the last available one.
func (p *Pool) mayEject(b *Backend) bool {
	if b.ejected || !b.healthy || len(p.Available()) <= 1 {
		return false
	}
	ejected := 1
	for _, o := range p.all {
		if o.ejected {
			ejected++
		}
	}
	return ejected*2 <= len(p.all)
}

// restore ends an ejection. timer identifies which one, because a health
// transition may have ended it early and a newer one may have begun.
func (p *Pool) restore(b *Backend, timer **time.Timer) {
	p.mu.Lock()
	if !b.ejected || b.timer != *timer {
		p.mu.Unlock()
		return
	}
	p.clearEjection(b)
	p.publish()
	p.mu.Unlock()
	p.onEvent(Event{Backend: b, Kind: Restored})
}

func (p *Pool) clearEjection(b *Backend) {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	b.ejected = false
}

func (p *Pool) publish() {
	next := make([]*Backend, 0, len(p.all))
	for _, b := range p.all {
		if b.healthy && !b.ejected {
			next = append(next, b)
		}
	}
	p.available.Store(&next)
}

// Status is a point-in-time view of one backend.
type Status struct {
	Name     string `json:"name"`
	Weight   int    `json:"weight"`
	State    string `json:"state"` // up, down or ejected
	Inflight int64  `json:"inflight"`
}

// Status describes every backend, in configuration order.
func (p *Pool) Status() []Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Status, len(p.all))
	for i, b := range p.all {
		state := "up"
		switch {
		case !b.healthy:
			state = "down"
		case b.ejected:
			state = "ejected"
		}
		out[i] = Status{Name: b.Name, Weight: b.Weight, State: state, Inflight: b.Inflight()}
	}
	return out
}

// Close stops any pending ejection timers.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range p.all {
		if b.timer != nil {
			b.timer.Stop()
		}
	}
}
