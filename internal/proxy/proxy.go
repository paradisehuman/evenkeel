// Package proxy forwards requests to backends, and retries on another one
// when that is safe.
package proxy

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
	"github.com/paradisehuman/evenkeel/internal/balance"
	"github.com/paradisehuman/evenkeel/internal/config"
	"github.com/paradisehuman/evenkeel/internal/metrics"
)

// Proxy is the client-facing http.Handler.
type Proxy struct {
	pool        *backend.Pool
	picker      balance.Picker
	metrics     *metrics.Metrics
	log         *slog.Logger
	maxAttempts int
	budget      *budget
	transport   *http.Transport
	reverse     *httputil.ReverseProxy
}

// New builds a proxy over the pool.
func New(pool *backend.Pool, picker balance.Picker, m *metrics.Metrics, log *slog.Logger, retry config.Retry, tr config.Transport) *Proxy {
	p := &Proxy{
		pool:        pool,
		picker:      picker,
		metrics:     m,
		log:         log,
		maxAttempts: retry.MaxAttempts,
		budget:      newBudget(retry.BudgetRatio, retry.BudgetBurst),
		transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: tr.DialTimeout.D()}).DialContext,
			TLSHandshakeTimeout:   tr.DialTimeout.D(),
			ResponseHeaderTimeout: tr.ResponseHeaderTimeout.D(),
			IdleConnTimeout:       tr.IdleConnTimeout.D(),
			MaxIdleConnsPerHost:   tr.MaxIdlePerBackend,
			DisableCompression:    true, // pass bodies through untouched
		},
	}
	p.reverse = &httputil.ReverseProxy{
		Rewrite:      rewrite,
		Transport:    roundTripper(p.roundTrip),
		ErrorHandler: p.fail,
		ErrorLog:     slog.NewLogLogger(log.Handler(), slog.LevelDebug),
		BufferPool:   &bufferPool{},
	}
	return p
}

// Close drops idle backend connections.
func (p *Proxy) Close() { p.transport.CloseIdleConnections() }

// exchange follows one client request through its attempts.
type exchange struct {
	http.ResponseWriter
	backend     *backend.Backend // holds an Acquire while not nil
	status      int
	writeFailed bool
}

type exchangeKey struct{}

// ServeHTTP implements http.Handler.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ex := &exchange{ResponseWriter: w}
	finished := false

	// Deferred, because ReverseProxy panics with http.ErrAbortHandler when
	// a response breaks off half way. The backend is held until here, not
	// until its headers arrive, so that long downloads and WebSockets count
	// as load for as long as they last.
	defer func() {
		if b := ex.backend; b != nil {
			b.Release()
			// Broken off, and not by the client: the backend died.
			broke := !finished && !ex.writeFailed && r.Context().Err() == nil
			failed := broke || badGateway(ex.status)
			p.metrics.Attempt(b, failed)
			if failed {
				p.pool.ReportFailure(b)
			} else {
				p.pool.ReportSuccess(b)
			}
		}
		p.metrics.Response(ex.status, time.Since(start))
	}()

	p.reverse.ServeHTTP(ex, r.WithContext(context.WithValue(r.Context(), exchangeKey{}, ex)))
	finished = true
}

func rewrite(pr *httputil.ProxyRequest) {
	// Replaces any X-Forwarded-* the client sent, which could be forged.
	pr.SetXForwarded()
	// ReverseProxy drops query parameters that it cannot parse. Deciding
	// what is valid is the backend's job, so put the original back.
	pr.Out.URL.RawQuery = pr.In.URL.RawQuery
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// roundTrip sends a request, trying other backends if one fails. It sits
// below ReverseProxy, so nothing has reached the client while it is deciding.
func (p *Proxy) roundTrip(req *http.Request) (*http.Response, error) {
	ex := req.Context().Value(exchangeKey{}).(*exchange)
	p.budget.earn()

	body := req.Body
	if body != nil {
		// The transport closes the body even when it fails to connect.
		// ReverseProxy closes the real one once every attempt is over.
		body = io.NopCloser(body)
	}

	candidates := p.pool.Available()
	if len(candidates) == 0 {
		// Fail open. Checks that fail everywhere at once are as likely to be
		// wrong as right, and trying costs little when the alternative is
		// certain failure.
		p.metrics.FailOpen.Add(1)
		candidates = p.pool.All()
	}
	b := p.pick(req, candidates)
	var tried []*backend.Backend
	for attempt := 1; ; attempt++ {
		out := req.WithContext(req.Context()) // a shallow copy
		out.URL = &url.URL{}
		*out.URL = *req.URL
		out.URL.Scheme, out.URL.Host = b.URL.Scheme, b.URL.Host
		out.Body = body

		b.Acquire()
		resp, err := p.transport.RoundTrip(out)
		if err == nil {
			ex.backend = b // released by ServeHTTP
			return resp, nil
		}
		b.Release()
		if req.Context().Err() != nil {
			return nil, err // the client left, which is nobody's failure
		}
		p.metrics.Attempt(b, true)
		p.pool.ReportFailure(b)
		p.log.Debug("attempt failed", "backend", b.Name, "attempt", attempt, "err", err)

		if attempt >= p.maxAttempts || !retryable(req, err) {
			return nil, err
		}
		tried = append(tried, b)
		// Look again, since the pool may have changed in the meantime.
		if now := p.pool.Available(); len(now) > 0 {
			candidates = now
		}
		candidates = slices.DeleteFunc(slices.Clone(candidates), func(b *backend.Backend) bool {
			return slices.Contains(tried, b)
		})
		if len(candidates) == 0 {
			return nil, err
		}
		b = p.pick(req, candidates)
		// The budget limits load, and a failed connection caused none.
		if !neverConnected(err) && !p.budget.spend() {
			p.metrics.BudgetExhausted.Add(1)
			return nil, err
		}
		p.metrics.Retries.Add(1)
	}
}

func (p *Proxy) pick(req *http.Request, candidates []*backend.Backend) *backend.Backend {
	ip, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		ip = req.RemoteAddr
	}
	return p.picker.Pick(ip, candidates)
}

// retryable reports whether sending the request again cannot do harm.
func retryable(req *http.Request, err error) bool {
	// Safe for any method, and the body is still unread.
	if neverConnected(err) {
		return true
	}
	// A slow backend is probably an overloaded one. Its request is still
	// running, and a second copy only adds load.
	if isTimeout(err) {
		return false
	}
	// The backend may have acted on it. Repeat only what is harmless to
	// repeat, and only without a body, part of which may be gone.
	if req.Body != nil && req.Body != http.NoBody {
		return false
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace,
		http.MethodPut, http.MethodDelete:
		return true
	}
	return false
}

// neverConnected reports whether the backend has seen nothing of the request.
func neverConnected(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// fail answers the client when there is no response to forward.
func (p *Proxy) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case r.Context().Err() != nil:
		// The client left. Status stays 0, which is counted as canceled.
	case isTimeout(err):
		http.Error(w, "backend timed out", http.StatusGatewayTimeout)
	default:
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// badGateway reports the statuses that mean "this instance cannot serve". A
// plain 500 is left out: it is usually a bug in one endpoint, and is the same
// on every backend.
func badGateway(status int) bool {
	return status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
}

// WriteHeader implements http.ResponseWriter.
func (ex *exchange) WriteHeader(status int) {
	// 1xx responses are followed by the real one, apart from 101.
	if status >= 200 || status == http.StatusSwitchingProtocols {
		ex.status = status
	}
	ex.ResponseWriter.WriteHeader(status)
}

// Write implements http.ResponseWriter.
func (ex *exchange) Write(b []byte) (int, error) {
	n, err := ex.ResponseWriter.Write(b)
	if err != nil {
		ex.writeFailed = true
	}
	return n, err
}

// Unwrap lets http.ResponseController reach Flush and Hijack.
func (ex *exchange) Unwrap() http.ResponseWriter { return ex.ResponseWriter }

// bufferPool reuses the 32 KiB buffers that ReverseProxy copies bodies with.
type bufferPool struct{ pool sync.Pool }

func (p *bufferPool) Get() []byte {
	if b, ok := p.pool.Get().(*[]byte); ok {
		return *b
	}
	return make([]byte, 32<<10)
}

func (p *bufferPool) Put(b []byte) { p.pool.Put(&b) }
