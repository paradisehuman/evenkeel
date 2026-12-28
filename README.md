# evenkeel

[![CI](https://github.com/paradisehuman/evenkeel/actions/workflows/ci.yml/badge.svg)](https://github.com/paradisehuman/evenkeel/actions/workflows/ci.yml)

An HTTP load balancer in Go that keeps serving when backends die, hang or slow down. One static
binary, no dependencies outside the standard library.

![Demo: a backend is killed, no request fails, and traffic returns when it restarts](docs/demo.gif)

*A real run of `go run ./demo`: backend 2 is killed and restarted, then backend 3 becomes 10 times
slower.*

- **Active health checks** with separate thresholds for going down and coming back
- **Passive ejection** of backends that fail live traffic, without waiting for the next check
- **Retries** on another backend, only when repeating is safe, and limited by a budget
- **Four algorithms:** power of two choices, least connections, smooth weighted round robin, and
  client IP hashing
- **WebSockets and streaming**, graceful shutdown, Prometheus metrics

## Quick start

```bash
go install github.com/paradisehuman/evenkeel/cmd/evenkeel@latest
```

Save this as `evenkeel.json`:

```json
{
  "listen": ":8080",
  "backends": [
    { "url": "http://127.0.0.1:9001" },
    { "url": "http://127.0.0.1:9002", "weight": 2 }
  ],
  "health_check": { "path": "/healthz" }
}
```

```bash
evenkeel -config evenkeel.json
```

[`evenkeel.example.json`](evenkeel.example.json) shows every setting; apart from the backends and
their weights, its values are the defaults. `evenkeel -check` validates a file and lists everything
that is wrong with it.

The admin listener, on `127.0.0.1:9090` by default, serves `/metrics` (Prometheus), `/status` (JSON),
`/healthz`, `/readyz` and `/debug/pprof/`. It has no authentication, so do not expose it.

## Architecture

```mermaid
flowchart LR
    client([Clients]) --> proxy

    subgraph evenkeel
        proxy["Proxy<br/>retries and budget"] -->|"candidates"| picker["Picker<br/>p2c, least_conn,<br/>round_robin, ip_hash"]
        snapshot[("Available backends<br/>immutable snapshot")] -->|"read without a lock"| proxy
        pool["Pool<br/>up, down, ejected"] -->|"publishes"| snapshot
        checker["Health checker"] -->|"passed or failed"| pool
        proxy -->|"live failures"| pool
        admin["Admin listener<br/>/metrics, /status"] -.-> pool
    end

    proxy ==> b1[Backend 1]
    proxy ==> b2[Backend 2]
    checker -.->|"GET /healthz"| b1
    checker -.->|"GET /healthz"| b2
    prometheus([Prometheus]) -.-> admin
```

| package | job |
|---|---|
| [`internal/proxy`](internal/proxy) | forwards requests, decides on retries |
| [`internal/balance`](internal/balance) | the algorithms |
| [`internal/backend`](internal/backend) | which backends are in rotation, and ejection |
| [`internal/health`](internal/health) | active checks |
| [`internal/metrics`](internal/metrics) | counters and the Prometheus format |
| [`internal/config`](internal/config) | the configuration file |
| [`internal/app`](internal/app) | wiring, admin listener, shutdown |

## Design decisions

**Requests never wait for health state.** The available backends are an immutable slice behind an
atomic pointer. Requests load it; the rare state change builds a new one under a lock.

**Two kinds of evidence, with different powers.** A backend that fails its active checks is out until
it passes them again. Failures on live traffic are quicker but weaker evidence: a bug that all backends
share looks just like an outage. So ejection is temporary, takes out at most half of the backends, and
never the last one.

**If everything looks down, try anyway.** Checks can fail while the service works, because of a broken
health endpoint or a firewall rule, and refusing everything would turn that into an outage. Requests go
to all backends until one passes again, and `evenkeel_fail_open_total` counts them.

**A plain 500 is not a health signal.** It is usually a bug in one endpoint, and the same on every
backend. Only connection errors, timeouts, responses that break off, and 502, 503 and 504 count.

**Retry only what cannot do harm.** If the connection was never made, any request can be repeated, body
included. If the backend may have seen the request, only idempotent methods without a body are. Timeouts
are never retried, because the slow request is still running and a copy adds load.

**Retries have a budget.** Each request earns 0.2 of a retry, up to 100 saved. In a long outage retries
add at most 20% load, rather than tripling it. A connection that was never made adds no load, so trying
elsewhere after one is free.

**Power of two choices by default.** It compares two random backends and takes the less loaded one. In
the benchmarks it matches least connections while its cost does not grow with the number of backends.

**In-flight means until the last byte.** A backend is busy until its response is finished, not until the
headers arrive, so long downloads and WebSockets count as load.

**No dependencies.** The metrics need under 200 lines rather than a client library. The price is JSON
instead of YAML for configuration, and unknown keys are errors so that a typo cannot pass unnoticed.

## Benchmarks

Linux container on an M1 Pro, with the load generator on the same machine:

| | result |
|---|---|
| peak throughput | 75,000 req/s, 13% below a minimal Go proxy with the same buffer pooling |
| requests lost when 1 of 3 backends is killed at 5,000 req/s | 0, against 17 to 19 without retries |
| p90 with one slow backend | 6 ms with `p2c`, 101 ms with `round_robin` |

[docs/benchmarks.md](docs/benchmarks.md) has the full numbers, the method, and what did not work: a
lock-free round robin, charging every retry to the budget, profile-guided optimization, and benchmarking on macOS.

## Limitations

- No TLS termination and no HTTP/2. Put it behind something that does those, or use HTTPS to the
  backends, which works.
- Configuration is read once. Changing it needs a restart.
- `X-Forwarded-For` from the client is replaced, not appended to, since it could be forged. Behind
  another proxy, `ip_hash` therefore sees that proxy's address.
- Health and load are known per process. Several evenkeel instances do not share them.

## Development

```bash
go test -race ./...
```

```bash
go run ./demo
```

`python3 demo/record.py` records the GIF again. It needs ffmpeg and Chrome.

## License

[MIT](LICENSE)
