// Package metrics counts what the balancer does and writes it in the
// Prometheus text format.
package metrics

import (
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
)

// Upper bounds of the latency histogram buckets.
var buckets = []time.Duration{
	500 * time.Microsecond, time.Millisecond, 2500 * time.Microsecond, 5 * time.Millisecond,
	10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond,
	250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2500 * time.Millisecond,
	5 * time.Second, 10 * time.Second,
}

// Metrics holds every counter. The backend set is fixed when it is created,
// so recording is only atomic additions, with no lock or map write.
type Metrics struct {
	pool     *backend.Pool
	backends map[*backend.Backend]*perBackend

	responses       [6]atomic.Uint64 // by status class; 0 is "client went away"
	latency         []atomic.Uint64  // one per bucket, plus +Inf
	latencySum      atomic.Int64     // nanoseconds
	Retries         atomic.Uint64
	BudgetExhausted atomic.Uint64
	NoBackend       atomic.Uint64
}

type perBackend struct {
	attempts    atomic.Uint64
	failures    atomic.Uint64
	probesOK    atomic.Uint64
	probesBad   atomic.Uint64
	transitions map[backend.EventKind]*atomic.Uint64
}

// New returns zeroed metrics for the backends.
func New(backends []*backend.Backend) *Metrics {
	m := &Metrics{
		backends: map[*backend.Backend]*perBackend{},
		latency:  make([]atomic.Uint64, len(buckets)+1),
	}
	for _, b := range backends {
		pb := &perBackend{transitions: map[backend.EventKind]*atomic.Uint64{}}
		for _, k := range transitionKinds {
			pb.transitions[k] = new(atomic.Uint64)
		}
		m.backends[b] = pb
	}
	return m
}

var transitionKinds = []backend.EventKind{backend.Healthy, backend.Unhealthy, backend.Ejected, backend.Restored}

// SetPool supplies the pool that the state gauges are read from.
func (m *Metrics) SetPool(p *backend.Pool) { m.pool = p }

// Response records a finished client request. Status 0 means that the client
// left before there was one.
func (m *Metrics) Response(status int, d time.Duration) {
	class := status / 100
	if class < 0 || class > 5 {
		class = 0
	}
	m.responses[class].Add(1)
	i := 0
	for i < len(buckets) && d > buckets[i] {
		i++
	}
	m.latency[i].Add(1)
	m.latencySum.Add(int64(d))
}

// Attempt records one try at a backend.
func (m *Metrics) Attempt(b *backend.Backend, failed bool) {
	m.backends[b].attempts.Add(1)
	if failed {
		m.backends[b].failures.Add(1)
	}
}

// Probe records one health check.
func (m *Metrics) Probe(b *backend.Backend, err error) {
	if err != nil {
		m.backends[b].probesBad.Add(1)
	} else {
		m.backends[b].probesOK.Add(1)
	}
}

// Event records a backend state change.
func (m *Metrics) Event(e backend.Event) { m.backends[e.Backend].transitions[e.Kind].Add(1) }

// Attempts returns how many requests have been sent to b.
func (m *Metrics) Attempts(b *backend.Backend) uint64 { return m.backends[b].attempts.Load() }

// WriteTo writes the Prometheus text exposition format.
func (m *Metrics) WriteTo(w io.Writer) (int64, error) {
	var s strings.Builder
	head := func(name, kind, help string) {
		fmt.Fprintf(&s, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
	}

	head("evenkeel_responses_total", "counter", "Finished client requests by status class.")
	for i := range m.responses {
		class := "canceled"
		if i > 0 {
			class = fmt.Sprintf("%dxx", i)
		}
		fmt.Fprintf(&s, "evenkeel_responses_total{class=%q} %d\n", class, m.responses[i].Load())
	}

	const hist = "evenkeel_request_duration_seconds"
	head(hist, "histogram", "Time from receiving a request to finishing its response.")
	var total uint64
	for i, le := range buckets {
		total += m.latency[i].Load()
		fmt.Fprintf(&s, "%s_bucket{le=\"%g\"} %d\n", hist, le.Seconds(), total)
	}
	total += m.latency[len(buckets)].Load()
	fmt.Fprintf(&s, "%s_bucket{le=\"+Inf\"} %d\n", hist, total)
	fmt.Fprintf(&s, "%s_sum %g\n", hist, time.Duration(m.latencySum.Load()).Seconds())
	fmt.Fprintf(&s, "%s_count %d\n", hist, total)

	single := func(name, help string, v uint64) {
		head(name, "counter", help)
		fmt.Fprintf(&s, "%s %d\n", name, v)
	}
	single("evenkeel_retries_total", "Attempts repeated on another backend.", m.Retries.Load())
	single("evenkeel_retry_budget_exhausted_total", "Retries skipped because the budget was spent.", m.BudgetExhausted.Load())
	single("evenkeel_no_backend_total", "Requests refused because no backend was available.", m.NoBackend.Load())

	each := func(name, kind, help string, value func(*backend.Backend, *perBackend) uint64) {
		head(name, kind, help)
		for _, b := range m.pool.All() {
			fmt.Fprintf(&s, "%s{backend=%q} %d\n", name, b.Name, value(b, m.backends[b]))
		}
	}
	each("evenkeel_backend_attempts_total", "counter", "Requests sent to the backend, retries included.",
		func(_ *backend.Backend, p *perBackend) uint64 { return p.attempts.Load() })
	each("evenkeel_backend_failures_total", "counter", "Attempts that failed or returned 502, 503 or 504.",
		func(_ *backend.Backend, p *perBackend) uint64 { return p.failures.Load() })
	each("evenkeel_backend_inflight", "gauge", "Requests the backend is serving now.",
		func(b *backend.Backend, _ *perBackend) uint64 { return uint64(max(0, b.Inflight())) })

	available := map[*backend.Backend]bool{}
	for _, b := range m.pool.Available() {
		available[b] = true
	}
	each("evenkeel_backend_available", "gauge", "1 if the backend is in rotation.",
		func(b *backend.Backend, _ *perBackend) uint64 {
			if available[b] {
				return 1
			}
			return 0
		})

	head("evenkeel_backend_transitions_total", "counter", "State changes by kind.")
	for _, b := range m.pool.All() {
		for _, k := range transitionKinds {
			fmt.Fprintf(&s, "evenkeel_backend_transitions_total{backend=%q,to=%q} %d\n",
				b.Name, string(k), m.backends[b].transitions[k].Load())
		}
	}
	head("evenkeel_health_checks_total", "counter", "Active health checks by result.")
	for _, b := range m.pool.All() {
		p := m.backends[b]
		fmt.Fprintf(&s, "evenkeel_health_checks_total{backend=%q,result=\"pass\"} %d\n", b.Name, p.probesOK.Load())
		fmt.Fprintf(&s, "evenkeel_health_checks_total{backend=%q,result=\"fail\"} %d\n", b.Name, p.probesBad.Load())
	}

	n, err := io.WriteString(w, s.String())
	return int64(n), err
}
