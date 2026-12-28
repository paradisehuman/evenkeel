package proxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
	"github.com/paradisehuman/evenkeel/internal/balance"
	"github.com/paradisehuman/evenkeel/internal/config"
	"github.com/paradisehuman/evenkeel/internal/metrics"
)

type rig struct {
	*httptest.Server
	pool    *backend.Pool
	metrics *metrics.Metrics
	proxy   *Proxy
}

// newRig starts a proxy over the given base URLs. Round robin starts with the
// first backend, so tests know which one gets the first request.
func newRig(t testing.TB, change func(*config.Config), urls ...string) *rig {
	t.Helper()
	cfg := config.Default()
	cfg.Ejection.ConsecutiveFailures = 0
	cfg.Transport.DialTimeout = config.Duration(20 * time.Second) // a busy machine is not a failure
	if change != nil {
		change(&cfg)
	}
	var bs []*backend.Backend
	for _, s := range urls {
		u, err := url.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		bs = append(bs, backend.New(u, 1))
	}
	m := metrics.New(bs)
	pool := backend.NewPool(bs, backend.EjectionPolicy{
		ConsecutiveFailures: cfg.Ejection.ConsecutiveFailures,
		BaseDuration:        time.Hour,
		MaxDuration:         time.Hour,
	}, m.Event)
	m.SetPool(pool)
	for _, b := range bs {
		pool.SetHealthy(b, true)
	}
	picker, err := balance.New("round_robin")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := New(pool, picker, m, log, cfg.Retry, cfg.Transport)
	srv := httptest.NewUnstartedServer(p)
	srv.Config.ErrorLog = slog.NewLogLogger(log.Handler(), slog.LevelError)
	srv.Start()
	t.Cleanup(func() {
		srv.Close()
		p.Close()
		pool.Close()
	})
	return &rig{srv, pool, m, p}
}

func serve(t testing.TB, h http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

func reply(s string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, s)
	}
}

// refusing returns the URL of a port that nothing listens on.
func refusing(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return "http://" + l.Addr().String()
}

// hangup accepts requests, reads them, and drops the connection.
func hangup(t testing.TB, hits *atomic.Int64) string {
	return serve(t, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			conn.Close()
		}
	})
}

func do(t testing.TB, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

func waitIdle(t *testing.T, p *backend.Pool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, b := range p.All() {
		for b.Inflight() != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("%s: inflight stuck at %d", b.Name, b.Inflight())
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestForwardsRequestFaithfully(t *testing.T) {
	r := newRig(t, nil, serve(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s %s host=%s xff=%s", r.Method, r.URL.RequestURI(), r.Host, r.Header.Get("X-Forwarded-For"))
	}))
	req, _ := http.NewRequest("GET", r.URL+"/a%2Fb?x=1;y=2&z=%zz", nil)
	req.Host = "shop.example"
	req.Header.Set("X-Forwarded-For", "6.6.6.6") // forged
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, _ := io.ReadAll(resp.Body)
	if want := "GET /a%2Fb?x=1;y=2&z=%zz host=shop.example xff=127.0.0.1"; string(got) != want {
		t.Errorf("backend saw %q\nwant        %q", got, want)
	}
}

func TestHTTPSBackend(t *testing.T) {
	srv := httptest.NewTLSServer(reply("secret"))
	defer srv.Close()
	r := newRig(t, nil, srv.URL)
	r.proxy.transport.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig
	if code, body := do(t, "GET", r.URL, ""); code != 200 || body != "secret" {
		t.Errorf("got %d %q", code, body)
	}
}

func TestRetriesWhenConnectionIsRefused(t *testing.T) {
	// Safe for every method, POST included, and the body has to survive.
	for _, method := range []string{"GET", "POST", "PATCH"} {
		var got atomic.Value
		r := newRig(t, nil, refusing(t), serve(t, func(_ http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			got.Store(string(b))
		}))
		if code, _ := do(t, method, r.URL, "payload"); code != 200 {
			t.Errorf("%s: status %d, want the retry to succeed", method, code)
		}
		if got.Load() != "payload" {
			t.Errorf("%s: body after retry = %q", method, got.Load())
		}
		if n := r.metrics.Retries.Load(); n != 1 {
			t.Errorf("%s: %d retries counted, want 1", method, n)
		}
	}
}

func TestRetryAfterBackendSawTheRequest(t *testing.T) {
	tests := []struct {
		method, body string
		wantCode     int
	}{
		{"GET", "", 200},
		{"DELETE", "", 200},
		{"POST", "", 502},      // may have taken effect
		{"PUT", "part", 502},   // the body is used up
		{"PATCH", "part", 502}, // both
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			var bad atomic.Int64
			r := newRig(t, nil, hangup(t, &bad), serve(t, reply("ok")))
			if code, _ := do(t, tt.method, r.URL, tt.body); code != tt.wantCode {
				t.Errorf("status %d, want %d", code, tt.wantCode)
			}
			if n := bad.Load(); n != 1 {
				t.Errorf("failing backend saw %d requests, want 1", n)
			}
		})
	}
}

func TestStopsAtMaxAttempts(t *testing.T) {
	var hits atomic.Int64
	r := newRig(t, func(c *config.Config) { c.Retry.MaxAttempts = 2 },
		hangup(t, &hits), hangup(t, &hits), hangup(t, &hits))
	if code, _ := do(t, "GET", r.URL, ""); code != 502 {
		t.Errorf("status %d, want 502", code)
	}
	if n := hits.Load(); n != 2 {
		t.Errorf("%d attempts, want 2", n)
	}
}

func TestRetryBudgetRunsOut(t *testing.T) {
	var hits atomic.Int64
	r := newRig(t, func(c *config.Config) {
		c.Retry = config.Retry{MaxAttempts: 2, BudgetRatio: 0, BudgetBurst: 3}
	}, hangup(t, &hits), hangup(t, &hits))
	for range 10 {
		do(t, "GET", r.URL, "")
	}
	if n := r.metrics.Retries.Load(); n != 3 {
		t.Errorf("%d retries, want the budget of 3", n)
	}
	if n := r.metrics.BudgetExhausted.Load(); n != 7 {
		t.Errorf("%d refused retries, want 7", n)
	}
}

// The budget is there to limit load, and a connection that was never made
// causes none. This is what keeps failing open from running dry.
func TestFailedConnectionsAreFreeToRetry(t *testing.T) {
	r := newRig(t, func(c *config.Config) {
		c.Retry = config.Retry{MaxAttempts: 2, BudgetRatio: 0, BudgetBurst: 0}
	}, refusing(t), serve(t, reply("ok")))
	for range 10 {
		if code, _ := do(t, "GET", r.URL, ""); code != 200 {
			t.Fatalf("status %d, want 200", code)
		}
	}
}

func TestBudgetEarnsBack(t *testing.T) {
	b := newBudget(0.2, 1)
	if !b.spend() || b.spend() {
		t.Fatal("a burst of 1 should allow exactly one retry")
	}
	for range 4 {
		b.earn()
	}
	if b.spend() {
		t.Error("4 requests at 0.2 should not pay for a retry")
	}
	b.earn()
	if !b.spend() {
		t.Error("5 requests at 0.2 should pay for a retry")
	}
}

func TestTimeoutIsNotRetried(t *testing.T) {
	var hits atomic.Int64
	slow := func(_ http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		<-r.Context().Done()
	}
	r := newRig(t, func(c *config.Config) {
		c.Transport.ResponseHeaderTimeout = config.Duration(30 * time.Millisecond)
	}, serve(t, slow), serve(t, slow))
	if code, _ := do(t, "GET", r.URL, ""); code != 504 {
		t.Errorf("status %d, want 504", code)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("%d backends were given the slow request, want 1", n)
	}
}

// Checks can fail while the service works: a broken /healthz, a firewall rule,
// an overloaded machine. Refusing everything would turn that into an outage.
func TestFailsOpenWhenEveryBackendLooksDown(t *testing.T) {
	r := newRig(t, nil, refusing(t), serve(t, reply("ok")))
	for _, b := range r.pool.All() {
		r.pool.SetHealthy(b, false)
	}
	for range 4 {
		if code, body := do(t, "GET", r.URL, ""); code != 200 || body != "ok" {
			t.Errorf("got %d %q, want the backend that works to be found", code, body)
		}
	}
	if n := r.metrics.FailOpen.Load(); n != 4 {
		t.Errorf("%d requests counted as fail-open, want 4", n)
	}
}

func TestEveryBackendReallyDown(t *testing.T) {
	r := newRig(t, nil, refusing(t), refusing(t))
	for _, b := range r.pool.All() {
		r.pool.SetHealthy(b, false)
	}
	if code, _ := do(t, "GET", r.URL, ""); code != 502 {
		t.Errorf("status %d, want 502", code)
	}
}

func TestDownBackendsAreNotUsedWhileOthersWork(t *testing.T) {
	var hits atomic.Int64
	r := newRig(t, nil, serve(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }), refusing(t))
	r.pool.SetHealthy(r.pool.All()[0], false)
	if code, _ := do(t, "GET", r.URL, ""); code != 502 {
		t.Errorf("status %d, want 502", code)
	}
	if hits.Load() != 0 {
		t.Error("a retry went to a backend that is marked down")
	}
}

func TestLiveFailuresEject(t *testing.T) {
	broken := map[string]http.HandlerFunc{
		"503": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) },
		"dies mid-response": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1000")
			_, _ = io.WriteString(w, "only the start")
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		},
	}
	for name, h := range broken {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, func(c *config.Config) { c.Ejection.ConsecutiveFailures = 2 },
				serve(t, h), serve(t, reply("ok")))
			for range 4 {
				if resp, err := http.Get(r.URL); err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			}
			waitIdle(t, r.pool)
			if got := r.pool.Status()[0].State; got != "ejected" {
				t.Errorf("state = %q, want ejected", got)
			}
		})
	}
}

func TestPlain500DoesNotEject(t *testing.T) {
	r := newRig(t, func(c *config.Config) { c.Ejection.ConsecutiveFailures = 1 },
		serve(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }), serve(t, reply("ok")))
	for range 4 {
		do(t, "GET", r.URL, "")
	}
	if n := len(r.pool.Available()); n != 2 {
		t.Errorf("%d available, want 2", n)
	}
}

func TestClientLeavingIsNotABackendFailure(t *testing.T) {
	started := make(chan struct{}, 1)
	r := newRig(t, func(c *config.Config) { c.Ejection.ConsecutiveFailures = 1 },
		serve(t, func(_ http.ResponseWriter, r *http.Request) {
			started <- struct{}{}
			<-r.Context().Done()
		}), serve(t, reply("ok")))
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-started
		cancel()
	}()
	req, _ := http.NewRequestWithContext(ctx, "GET", r.URL, nil)
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
		t.Fatal("request should have been canceled")
	}
	waitIdle(t, r.pool)
	if n := len(r.pool.Available()); n != 2 {
		t.Errorf("%d available, want 2", n)
	}
	if n := r.metrics.Retries.Load(); n != 0 {
		t.Errorf("%d retries for a client that left", n)
	}
}

func TestStreamsWithoutBuffering(t *testing.T) {
	release := make(chan struct{})
	r := newRig(t, nil, serve(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "first\n")
		_ = http.NewResponseController(w).Flush()
		<-release
		_, _ = io.WriteString(w, "second\n")
	}))
	resp, err := http.Get(r.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	br := bufio.NewReader(resp.Body)
	// If anything buffered, this would block until release is closed.
	if line, _ := br.ReadString('\n'); line != "first\n" {
		t.Fatalf("got %q", line)
	}
	if n := r.pool.All()[0].Inflight(); n != 1 {
		t.Errorf("inflight = %d while the body is streaming, want 1", n)
	}
	close(release)
	if line, _ := br.ReadString('\n'); line != "second\n" {
		t.Fatalf("got %q", line)
	}
	waitIdle(t, r.pool)
}

func TestProtocolUpgrade(t *testing.T) {
	r := newRig(t, nil, serve(t, func(w http.ResponseWriter, _ *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		fmt.Fprint(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		_, _ = io.Copy(conn, rw)
	}))
	conn, err := net.Dial("tcp", strings.TrimPrefix(r.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil || resp.StatusCode != 101 {
		t.Fatalf("response %v, error %v", resp, err)
	}
	fmt.Fprint(conn, "ping\n")
	if line, err := br.ReadString('\n'); line != "ping\n" {
		t.Fatalf("echo = %q, %v", line, err)
	}
	if n := r.pool.All()[0].Inflight(); n != 1 {
		t.Errorf("inflight = %d with an open connection, want 1", n)
	}
	conn.Close()
	waitIdle(t, r.pool)
}

type discard struct{ h http.Header }

func (d discard) Header() http.Header         { return d.h }
func (d discard) Write(b []byte) (int, error) { return len(b), nil }
func (d discard) WriteHeader(int)             {}

// BenchmarkBufferPool measures what reusing copy buffers is worth.
func BenchmarkBufferPool(b *testing.B) {
	for _, size := range []int{1 << 10, 1 << 20} {
		url := serve(b, reply(strings.Repeat("x", size)))
		for _, pooled := range []bool{true, false} {
			b.Run(fmt.Sprintf("size=%d/pooled=%t", size, pooled), func(b *testing.B) {
				r := newRig(b, nil, url)
				if !pooled {
					r.proxy.reverse.BufferPool = nil
				}
				b.SetBytes(int64(size))
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						req := httptest.NewRequest("GET", "/", nil)
						r.proxy.ServeHTTP(discard{http.Header{}}, req)
					}
				})
			})
		}
	}
}
