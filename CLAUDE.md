# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

evenkeel is an HTTP load balancer in Go: one static binary, standard library only.

## Commands

```bash
go test -race ./...                                          # all tests
go test -race -run 'TestThresholds$' ./internal/health       # one test
go test -run '^$' -bench . ./internal/balance                # microbenchmarks
go run ./cmd/evenkeel -config evenkeel.example.json          # run it (-debug logs failed attempts and checks)
go run ./demo                                                # self-contained demo with its own backends
```

CI also requires these to pass:

```bash
go vet ./...
gofmt -l .                                                   # must print nothing
go mod tidy -diff
go run honnef.co/go/tools/cmd/staticcheck@latest ./...
go run golang.org/x/vuln/cmd/govulncheck@latest ./...
go run ./cmd/evenkeel -check -config evenkeel.example.json
```

CI tests on Linux and macOS with both Go 1.23 and the latest release, so do not use standard library APIs newer
than 1.23. Pushing a `v*` tag builds and publishes a release.

End-to-end benchmarks are `bench/linux.sh overhead slow failover idle tune` (needs Docker). On macOS, prefer it to
`go run ./bench <scenario>`, whose results there were unreliable.

## Architecture

`internal/app.Run` wires everything together; `cmd/evenkeel`, `demo`, `bench` and the end-to-end tests all go
through it or the binary. `Run` calls `ready` with the actual addresses, so callers can listen on port 0.

**State lives in `backend.Pool`.** Two sources write to it: `health.Checker` through `SetHealthy`, and the proxy
through `ReportFailure`/`ReportSuccess`, which drive passive ejection. The two are deliberately unequal: ejection is
temporary, limited to half of the backends and never the last available one, and a passing health transition clears
it. Requests read `Pool.Available()`, an immutable slice behind an atomic pointer, without locking. The health
fields of `Backend` are guarded by `Pool.mu`, and every change to them must be followed by `publish()`. Callers must
not modify the slices from `Available()` or `All()`.

**Request path (`internal/proxy`).** The retry loop is `Proxy.roundTrip`, installed as the `Transport` *below*
`httputil.ReverseProxy`, so nothing has reached the client while it decides. An `exchange` in the request context
links it to `ServeHTTP`:

- A failed attempt is released and reported inside `roundTrip`.
- A successful one stores its backend in `exchange.backend` and is released and reported in the deferred function in
  `ServeHTTP`. In-flight therefore lasts until the last byte, and a response that breaks off half way
  (`http.ErrAbortHandler` panic) still counts as a backend failure.
- A client that leaves is not a failure for anyone. It is recorded as status 0, "canceled" in the metrics.

**Metrics** are keyed by `*backend.Backend` and fixed at construction, so recording is only atomic additions. The pool
needs the metrics for its events and the metrics need the pool for gauges, hence `metrics.New`, then
`backend.NewPool`, then `SetPool`.

**Shutdown.** Health checks and the admin listener outlive the serving context on purpose: while draining, retries
still need backend state and `/readyz` must report 503.

## Decisions to preserve

The reasoning is in the README under "Design decisions". The behavior that is easy to break by accident:

- If no backend is available, requests go to all of them (fail open).
- A plain 500 is not a health signal. Connection errors, timeouts, broken-off responses, 502, 503 and 504 are.
- A failed dial can be retried for any method, and does not spend the retry budget. After that point only idempotent
  requests without a body are retried, and timeouts never are.
- `ip_hash` must map clients the same way in every process, so its hash has no random seed.
- No dependencies outside the standard library.

`docs/benchmarks.md` lists optimizations that were measured and rejected (lock-free round robin, PGO and others).
Check it before proposing a performance change.

## Changes that span files

- **New setting:** the struct, `Default()` and `Validate()` in `internal/config`, plus `evenkeel.example.json`, which
  shows every setting and, apart from the backends, uses the default values. `Validate` reports all problems at once.
  Unknown JSON keys are errors.
- **New algorithm:** `balance.New` and `config.Algorithms`.

## Tests

Tests must not depend on machine speed. They use long dial timeouts, wait for a condition (`eventually`, or a
channel of pool events) instead of sleeping, and the health tests run over an in-memory network. In
`internal/proxy`, `newRig` uses round robin so that the first backend listed gets the first request, and turns
ejection off unless a test enables it.
