package app

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paradisehuman/evenkeel/internal/config"
)

type instance struct {
	public, admin string
	stop          context.CancelFunc
	done          chan error
}

func start(t *testing.T, change func(*config.Config), backends ...string) *instance {
	t.Helper()
	cfg := config.Default()
	cfg.Listen, cfg.AdminListen = "127.0.0.1:0", "127.0.0.1:0"
	cfg.HealthCheck.Interval = config.Duration(10 * time.Millisecond)
	// A busy machine is not a failure.
	cfg.HealthCheck.Timeout = config.Duration(20 * time.Second)
	cfg.Transport.DialTimeout = config.Duration(20 * time.Second)
	for _, u := range backends {
		cfg.Backends = append(cfg.Backends, config.Backend{URL: u, Weight: 1})
	}
	if change != nil {
		change(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	in := &instance{stop: cancel, done: make(chan error, 1)}
	ready := make(chan struct{})
	go func() {
		in.done <- Run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(p, a net.Addr) {
			in.public, in.admin = "http://"+p.String(), "http://"+a.String()
			close(ready)
		})
	}()
	select {
	case <-ready:
	case err := <-in.done:
		t.Fatalf("did not start: %v", err)
	}
	t.Cleanup(cancel)
	return in
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func ok(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }

// The reason this program exists: a backend dies under load, and no client
// notices. Then it comes back and gets traffic again.
func TestBackendDiesUnderLoad(t *testing.T) {
	a, b := httptest.NewServer(http.HandlerFunc(ok)), httptest.NewServer(http.HandlerFunc(ok))
	defer a.Close()
	in := start(t, nil, a.URL, b.URL)

	var sent, failed atomic.Int64
	loadCtx, stopLoad := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 16}}
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for loadCtx.Err() == nil {
				sent.Add(1)
				resp, err := client.Get(in.public)
				if err != nil {
					failed.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != 200 {
					failed.Add(1)
				}
			}
		}()
	}

	status := func() Status {
		_, body := get(t, in.admin+"/status")
		var s Status
		if err := json.Unmarshal([]byte(body), &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	eventually(t, "both backends have traffic", func() bool {
		s := status()
		return s.Backends[0].Attempts > 50 && s.Backends[1].Attempts > 50
	})

	addr := b.Listener.Addr().String()
	b.Listener.Close()
	b.CloseClientConnections()
	eventually(t, "b is marked down", func() bool { return status().Backends[1].State == "down" })

	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the port was taken by another process: %v", err)
	}
	revived := &httptest.Server{Listener: l, Config: &http.Server{Handler: http.HandlerFunc(ok)}}
	revived.Start()
	defer revived.Close()
	before := status().Backends[1].Attempts
	eventually(t, "b has traffic again", func() bool {
		s := status()
		return s.Backends[1].State == "up" && s.Backends[1].Attempts > before+50
	})

	stopLoad()
	wg.Wait()
	client.CloseIdleConnections()
	if n := failed.Load(); n != 0 {
		t.Errorf("%d of %d requests failed, want none", n, sent.Load())
	}
}

func TestShutdownFinishesInflightRequests(t *testing.T) {
	arrived, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(arrived)
			<-release
		}
		ok(w, r)
	}))
	defer srv.Close()
	in := start(t, nil, srv.URL)

	result := make(chan string, 1)
	go func() {
		resp, err := http.Get(in.public + "/slow")
		if err != nil {
			result <- err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		result <- string(b)
	}()
	<-arrived
	in.stop()
	eventually(t, "readyz reports the shutdown", func() bool {
		code, _ := get(t, in.admin+"/readyz")
		return code == 503
	})
	close(release)
	if got := <-result; got != "ok" {
		t.Errorf("in-flight request got %q", got)
	}
	if err := <-in.done; err != nil {
		t.Errorf("Run = %v", err)
	}
}

func TestShutdownGivesUpAfterTimeout(t *testing.T) {
	arrived := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stuck" {
			close(arrived)
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	in := start(t, func(c *config.Config) { c.ShutdownTimeout = config.Duration(20 * time.Millisecond) }, srv.URL)
	go func() {
		if resp, err := http.Get(in.public + "/stuck"); err == nil {
			resp.Body.Close()
		}
	}()
	<-arrived
	in.stop()
	if err := <-in.done; err == nil || !strings.Contains(err.Error(), "cut off") {
		t.Errorf("Run = %v, want an error about cut off requests", err)
	}
}

func TestAdminEndpoints(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(ok))
	defer srv.Close()
	in := start(t, nil, srv.URL)
	get(t, in.public)
	for path, want := range map[string]string{
		"/healthz": "ok",
		"/readyz":  "ok",
		"/metrics": "evenkeel_backend_available{backend=",
		"/status":  `"state": "up"`,
	} {
		if code, body := get(t, in.admin+path); code != 200 || !strings.Contains(body, want) {
			t.Errorf("%s = %d %q, want it to contain %q", path, code, body, want)
		}
	}
	if _, body := get(t, in.public+"/metrics"); body != "ok" {
		t.Error("/metrics on the public listener was not forwarded to the backend")
	}
}

func TestPortConflictIsAnError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	cfg := config.Default()
	cfg.Listen, cfg.AdminListen = l.Addr().String(), ""
	cfg.Backends = []config.Backend{{URL: "http://127.0.0.1:1", Weight: 1}}
	if err := Run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), nil); err == nil {
		t.Error("Run succeeded on a port that is in use")
	}
}
