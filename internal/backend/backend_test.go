package backend

import (
	"fmt"
	"net/url"
	"sync"
	"testing"
	"time"
)

var policy = EjectionPolicy{ConsecutiveFailures: 3, BaseDuration: time.Hour, MaxDuration: 4 * time.Hour}

func newPool(t *testing.T, n int, policy EjectionPolicy) (*Pool, chan Event) {
	t.Helper()
	events := make(chan Event, 1000)
	var bs []*Backend
	for i := range n {
		bs = append(bs, New(&url.URL{Scheme: "http", Host: fmt.Sprintf("b%d", i)}, 1))
	}
	p := NewPool(bs, policy, func(e Event) { events <- e })
	t.Cleanup(p.Close)
	for _, b := range bs {
		p.SetHealthy(b, true)
		<-events
	}
	return p, events
}

func fail(p *Pool, b *Backend, times int) {
	for range times {
		p.ReportFailure(b)
	}
}

func TestBackendsStartOutOfRotation(t *testing.T) {
	p := NewPool([]*Backend{New(&url.URL{Host: "a"}, 1)}, policy, nil)
	if n := len(p.Available()); n != 0 {
		t.Fatalf("%d available before any health check, want 0", n)
	}
	p.SetHealthy(p.All()[0], true)
	if n := len(p.Available()); n != 1 {
		t.Fatalf("%d available after passing, want 1", n)
	}
}

func TestEjectsOnlyOnConsecutiveFailures(t *testing.T) {
	p, _ := newPool(t, 2, policy)
	b := p.All()[0]
	fail(p, b, 2)
	p.ReportSuccess(b)
	fail(p, b, 2)
	if n := len(p.Available()); n != 2 {
		t.Fatalf("ejected without 3 failures in a row: %d available", n)
	}
	fail(p, b, 1)
	if n := len(p.Available()); n != 1 {
		t.Fatalf("%d available after 3 in a row, want 1", n)
	}
	if got := p.Status()[0].State; got != "ejected" {
		t.Errorf("state = %q, want ejected", got)
	}
}

func TestEjectionNeverTakesMoreThanHalf(t *testing.T) {
	for n, want := range map[int]int{1: 1, 2: 1, 3: 2, 4: 2, 5: 3} {
		p, _ := newPool(t, n, policy)
		for _, b := range p.All() {
			fail(p, b, 10)
		}
		if got := len(p.Available()); got != want {
			t.Errorf("%d backends all failing: %d left available, want %d", n, got, want)
		}
	}
}

func TestEjectionSparesLastAvailable(t *testing.T) {
	p, _ := newPool(t, 4, policy)
	for _, b := range p.All()[1:] {
		p.SetHealthy(b, false)
	}
	fail(p, p.All()[0], 10)
	if n := len(p.Available()); n != 1 {
		t.Fatalf("%d available, want the last healthy backend to be kept", n)
	}
}

func TestEjectionEndsAndGrows(t *testing.T) {
	p, events := newPool(t, 2, EjectionPolicy{1, 20 * time.Millisecond, 50 * time.Millisecond})
	b := p.All()[0]
	for _, want := range []time.Duration{20, 40, 50} {
		p.ReportFailure(b)
		if e := <-events; e.Kind != Ejected || e.For != want*time.Millisecond {
			t.Fatalf("got %s for %v, want ejected for %v", e.Kind, e.For, want*time.Millisecond)
		}
		if e := <-events; e.Kind != Restored {
			t.Fatalf("got %s, want restored", e.Kind)
		}
		if n := len(p.Available()); n != 2 {
			t.Fatalf("%d available after the ejection ended, want 2", n)
		}
	}
}

func TestEjectionHistoryIsForgotten(t *testing.T) {
	p, events := newPool(t, 2, EjectionPolicy{1, 5 * time.Millisecond, 20 * time.Millisecond})
	b := p.All()[0]
	p.ReportFailure(b)
	<-events
	<-events
	time.Sleep(60 * time.Millisecond)
	p.ReportFailure(b)
	if e := <-events; e.For != 5*time.Millisecond {
		t.Errorf("ejected for %v after a long quiet spell, want the base duration", e.For)
	}
}

func TestRecoveryClearsEjection(t *testing.T) {
	p, _ := newPool(t, 2, policy)
	b := p.All()[0]
	fail(p, b, 3)
	p.SetHealthy(b, false)
	p.SetHealthy(b, true)
	if n := len(p.Available()); n != 2 {
		t.Fatalf("%d available: a backend that recovered must not wait out an old ejection", n)
	}
}

// Run with -race: requests, health checks and ejection timers all at once.
func TestConcurrentUse(t *testing.T) {
	p, _ := newPool(t, 4, EjectionPolicy{2, time.Microsecond, 10 * time.Microsecond})
	p.onEvent = func(Event) {}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 500 {
				b := p.All()[(g+i)%4]
				b.Acquire()
				switch i % 5 {
				case 0:
					p.SetHealthy(b, i%2 == 0)
				case 1:
					p.ReportSuccess(b)
				default:
					p.ReportFailure(b)
				}
				p.Status()
				b.Release()
			}
		}()
	}
	wg.Wait()
	for _, b := range p.All() {
		if n := b.Inflight(); n != 0 {
			t.Errorf("%s: inflight = %d after everything finished", b.Name, n)
		}
	}
}
