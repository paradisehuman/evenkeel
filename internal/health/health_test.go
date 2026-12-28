package health

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
)

// memoryNet is a network without the kernel, so that ports, firewalls and a
// busy machine cannot decide whether a test passes.
type memoryNet struct {
	conns  chan net.Conn
	closed chan struct{}
}

func (n *memoryNet) Accept() (net.Conn, error) {
	select {
	case c := <-n.conns:
		return c, nil
	case <-n.closed:
		return nil, net.ErrClosed
	}
}

func (n *memoryNet) Close() error {
	close(n.closed)
	return nil
}

func (n *memoryNet) Addr() net.Addr { return &net.TCPAddr{} }

func (n *memoryNet) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case n.conns <- server:
		return client, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// setup starts a server using h and a checker probing it every millisecond.
func setup(t *testing.T, h http.HandlerFunc, opts Options) (*backend.Pool, chan backend.Event) {
	t.Helper()
	network := &memoryNet{conns: make(chan net.Conn), closed: make(chan struct{})}
	srv := &http.Server{Handler: h}
	go func() { _ = srv.Serve(network) }()
	u := &url.URL{Scheme: "http", Host: "backend"}
	events := make(chan backend.Event, 100)
	pool := backend.NewPool([]*backend.Backend{backend.New(u, 1)}, backend.EjectionPolicy{},
		func(e backend.Event) { events <- e })

	opts.Path = "/healthz"
	opts.Interval = time.Millisecond
	if opts.Timeout == 0 {
		opts.Timeout = 20 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := New(pool, opts)
	c.client.Transport.(*http.Transport).DialContext = network.dial
	c.Start(ctx)
	t.Cleanup(func() {
		cancel()
		c.Wait()
		_ = srv.Close()
	})
	return pool, events
}

func next(t *testing.T, events chan backend.Event) backend.EventKind {
	t.Helper()
	select {
	case e := <-events:
		return e.Kind
	case <-time.After(20 * time.Second):
		t.Fatal("no state change")
		return ""
	}
}

func TestStartWaitsForFirstResult(t *testing.T) {
	pool, _ := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("probed %s", r.URL.Path)
		}
	}, Options{HealthyThreshold: 5, UnhealthyThreshold: 5})
	if n := len(pool.Available()); n != 1 {
		t.Fatalf("%d available right after Start, want 1", n)
	}
}

func TestThresholds(t *testing.T) {
	// Which probes fail. The lone failure must not count, three in a row
	// must. After that one success is too few, two are enough.
	const script = ".x..xxxx.x....................."
	var n atomic.Int64
	_, events := setup(t, func(w http.ResponseWriter, _ *http.Request) {
		if i := int(n.Add(1)) - 1; i < len(script) && script[i] == 'x' {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}, Options{HealthyThreshold: 2, UnhealthyThreshold: 3})

	for i, want := range []struct {
		kind  backend.EventKind
		after int64
	}{{backend.Healthy, 1}, {backend.Unhealthy, 7}, {backend.Healthy, 12}} {
		if got := next(t, events); got != want.kind {
			t.Fatalf("change %d = %s, want %s", i, got, want.kind)
		}
		if seen := n.Load(); seen < want.after {
			t.Errorf("%s after %d probes, want at least %d", want.kind, seen, want.after)
		}
	}
	if len(events) != 0 {
		t.Errorf("unexpected extra change: %s", next(t, events))
	}
}

// Backends are often started together with the balancer. The threshold guards
// against flapping, which a backend that was never up cannot do.
func TestOnePassIsEnoughTheFirstTime(t *testing.T) {
	var n atomic.Int64
	_, events := setup(t, func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1)%2 == 1 { // never two passes in a row
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}, Options{HealthyThreshold: 2, UnhealthyThreshold: 2})
	if got := next(t, events); got != backend.Healthy {
		t.Errorf("change = %s, want healthy", got)
	}
}

func TestFailingProbes(t *testing.T) {
	tests := map[string]http.HandlerFunc{
		"redirect": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		},
		"slow headers": func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
		"slow body": func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
		},
	}
	for name, h := range tests {
		t.Run(name, func(t *testing.T) {
			pool, _ := setup(t, h, Options{Timeout: 30 * time.Millisecond, HealthyThreshold: 1, UnhealthyThreshold: 1})
			if n := len(pool.Available()); n != 0 {
				t.Errorf("backend is in rotation, want it out")
			}
		})
	}
}
