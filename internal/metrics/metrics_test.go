package metrics

import (
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
)

func TestWriteTo(t *testing.T) {
	b := backend.New(&url.URL{Host: "a:1"}, 1)
	m := New([]*backend.Backend{b})
	pool := backend.NewPool([]*backend.Backend{b}, backend.EjectionPolicy{}, m.Event)
	m.SetPool(pool)

	pool.SetHealthy(b, true)
	b.Acquire()
	m.Attempt(b, false)
	m.Attempt(b, true)
	m.Probe(b, errors.New("down"))
	m.Response(200, time.Millisecond) // on a boundary: belongs in le="0.001"
	m.Response(503, 3*time.Millisecond)
	m.Response(0, time.Minute)
	m.Retries.Add(4)

	var s strings.Builder
	if _, err := m.WriteTo(&s); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`evenkeel_responses_total{class="2xx"} 1`,
		`evenkeel_responses_total{class="5xx"} 1`,
		`evenkeel_responses_total{class="canceled"} 1`,
		`evenkeel_request_duration_seconds_bucket{le="0.0005"} 0`,
		`evenkeel_request_duration_seconds_bucket{le="0.001"} 1`,
		`evenkeel_request_duration_seconds_bucket{le="0.005"} 2`,
		`evenkeel_request_duration_seconds_bucket{le="+Inf"} 3`,
		`evenkeel_request_duration_seconds_count 3`,
		`evenkeel_retries_total 4`,
		`evenkeel_backend_attempts_total{backend="a:1"} 2`,
		`evenkeel_backend_failures_total{backend="a:1"} 1`,
		`evenkeel_backend_inflight{backend="a:1"} 1`,
		`evenkeel_backend_available{backend="a:1"} 1`,
		`evenkeel_backend_transitions_total{backend="a:1",to="healthy"} 1`,
		`evenkeel_health_checks_total{backend="a:1",result="fail"} 1`,
	} {
		if !strings.Contains(s.String(), want+"\n") {
			t.Errorf("missing line %s", want)
		}
	}
}
