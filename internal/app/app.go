// Package app wires the parts into a running load balancer.
package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
	"github.com/paradisehuman/evenkeel/internal/balance"
	"github.com/paradisehuman/evenkeel/internal/config"
	"github.com/paradisehuman/evenkeel/internal/health"
	"github.com/paradisehuman/evenkeel/internal/metrics"
	"github.com/paradisehuman/evenkeel/internal/proxy"
)

// Status is the body of GET /status on the admin listener.
type Status struct {
	Algorithm string          `json:"algorithm"`
	Retries   uint64          `json:"retries"`
	Backends  []BackendStatus `json:"backends"`
}

// BackendStatus is one backend in Status.
type BackendStatus struct {
	backend.Status
	Attempts uint64 `json:"attempts"`
}

// Run serves until ctx is done, then lets in-flight requests finish. ready, if
// not nil, is called once traffic is accepted, with the actual addresses;
// admin is nil when the admin listener is turned off.
func Run(ctx context.Context, cfg config.Config, log *slog.Logger, ready func(public, admin net.Addr)) error {
	backends := make([]*backend.Backend, len(cfg.Backends))
	for i, b := range cfg.Backends {
		u, err := url.Parse(b.URL)
		if err != nil {
			return err
		}
		backends[i] = backend.New(u, b.Weight)
	}
	picker, err := balance.New(cfg.Algorithm)
	if err != nil {
		return err
	}

	m := metrics.New(backends)
	pool := backend.NewPool(backends, backend.EjectionPolicy{
		ConsecutiveFailures: cfg.Ejection.ConsecutiveFailures,
		BaseDuration:        cfg.Ejection.BaseDuration.D(),
		MaxDuration:         cfg.Ejection.MaxDuration.D(),
	}, func(e backend.Event) {
		m.Event(e)
		level := slog.LevelInfo
		if e.Kind == backend.Unhealthy || e.Kind == backend.Ejected {
			level = slog.LevelWarn
		}
		args := []any{"backend", e.Backend.Name, "state", string(e.Kind)}
		if e.Kind == backend.Ejected {
			args = append(args, "for", e.For)
		}
		log.Log(context.Background(), level, "backend changed", args...)
	})
	m.SetPool(pool)
	defer pool.Close()

	// Bind before probing, so that a port conflict is reported at once.
	public, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer public.Close()
	var admin net.Listener
	if cfg.AdminListen != "" {
		if admin, err = net.Listen("tcp", cfg.AdminListen); err != nil {
			return err
		}
		defer admin.Close()
	}

	// Checks have their own context and outlive ctx: while draining, retries
	// still need to know which backends are up.
	checkCtx, stopChecks := context.WithCancel(context.Background())
	checker := health.New(pool, health.Options{
		Path:               cfg.HealthCheck.Path,
		Interval:           cfg.HealthCheck.Interval.D(),
		Timeout:            cfg.HealthCheck.Timeout.D(),
		HealthyThreshold:   cfg.HealthCheck.HealthyThreshold,
		UnhealthyThreshold: cfg.HealthCheck.UnhealthyThreshold,
		OnResult: func(b *backend.Backend, err error) {
			m.Probe(b, err)
			if err != nil {
				log.Debug("health check failed", "backend", b.Name, "err", err)
			}
		},
	})
	checker.Start(checkCtx)
	defer checker.Wait()
	defer stopChecks()

	p := proxy.New(pool, picker, m, log, cfg.Retry, cfg.Transport)
	defer p.Close()
	srv := &http.Server{
		Handler: p,
		// No read or write timeout: they would cut off slow uploads and
		// long streams. This one is enough to stop slowloris clients.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}
	errc := make(chan error, 2)
	go func() { errc <- srv.Serve(public) }()

	var draining atomic.Bool
	var adminAddr net.Addr
	if admin != nil {
		adminSrv := &http.Server{
			Handler:           adminHandler(cfg.Algorithm, pool, m, &draining),
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() { errc <- adminSrv.Serve(admin) }()
		defer adminSrv.Close() // last, so that metrics are there while draining
		adminAddr = admin.Addr()
	}

	log.Info("ready", "listen", public.Addr().String(), "algorithm", cfg.Algorithm,
		"backends", len(backends), "available", len(pool.Available()))
	if ready != nil {
		ready(public.Addr(), adminAddr)
	}

	select {
	case err := <-errc:
		_ = srv.Close()
		return err
	case <-ctx.Done():
	}

	draining.Store(true)
	log.Info("shutting down", "timeout", cfg.ShutdownTimeout.D())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.D())
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("requests still running after %v were cut off", cfg.ShutdownTimeout.D())
		}
		return err
	}
	log.Info("stopped")
	return nil
}

func adminHandler(algorithm string, pool *backend.Pool, m *metrics.Metrics, draining *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = m.WriteTo(w)
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		s := Status{Algorithm: algorithm, Retries: m.Retries.Load()}
		for i, b := range pool.Status() {
			s.Backends = append(s.Backends, BackendStatus{b, m.Attempts(pool.All()[i])})
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(s)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		switch {
		case draining.Load():
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
		case len(pool.Available()) == 0:
			http.Error(w, "no backend available", http.StatusServiceUnavailable)
		default:
			fmt.Fprintln(w, "ok")
		}
	})
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	return mux
}
