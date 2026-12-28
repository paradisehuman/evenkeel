# Benchmarks

Measured on 28 December 2026 on an Apple M1 Pro (10 cores), Go 1.23.2, in a Linux arm64 container under
Docker Desktop. Backends, balancer and load generator are separate processes on
the same machine, so they compete for CPU. Read the results as comparisons, not as what a server of
your own would reach.

The failover results are from the v1.0.0 code. Everything else was measured at commit `099125e`, shortly
before it. The proxy changes in between only affect requests whose first attempt fails, or that arrive
while no backend is available. Repeating the throughput tests on the final code was tried, but another
job was using the machine and even the "no proxy" row varied fourfold, so those runs were discarded.

```bash
bench/linux.sh overhead slow failover idle tune   # Linux container
go run ./bench overhead                           # directly on this machine
```

## What does the proxy cost?

64 connections, 1 KiB responses, three interleaved rounds. Each cell is the median, with the lowest and
highest round in brackets. The latency columns are at a fixed 10,000 req/s.

| target | max req/s | CPU µs/req | p50 ms | p99 ms |
|---|---|---|---|---|
| no proxy | 332,988 (330,312 to 359,165) | - | 0.175 (0.175 to 0.178) | 0.813 (0.551 to 1.444) |
| minimal `ReverseProxy` | 35,182 (35,100 to 35,750) | 122.8 (120.2 to 123.9) | 0.206 (0.206 to 0.214) | 0.662 (0.661 to 0.902) |
| same, with a buffer pool | 86,605 (84,122 to 86,682) | 51.1 (50.9 to 52.8) | 0.193 (0.191 to 0.195) | 0.504 (0.491 to 0.532) |
| **evenkeel** | 75,366 (75,034 to 77,109) | 59.1 (58.7 to 60.2) | 0.202 (0.201 to 0.203) | 0.545 (0.540 to 0.604) |

The fair comparison is the third row: health tracking, load-aware picking, retries and metrics cost
about 8 µs of CPU per request, or 13% of peak throughput. The second row is what
`httputil.ReverseProxy` does out of the box, where it allocates a 32 KiB buffer for every response.

The p99 of "no proxy" is no better than the others. At this rate it is scheduling noise, so this test
cannot tell the p99s apart.

## What if one backend is slow?

2,000 req/s over three backends that take 5, 5 and 100 ms. Two rounds, which agreed within 0.1 ms up
to the p99; this is the first.

| algorithm | p50 ms | p90 ms | p99 ms |
|---|---|---|---|
| `round_robin` | 5.66 | 100.86 | 101.42 |
| `least_conn` | 5.60 | 6.21 | 101.09 |
| `p2c` | 5.60 | 6.29 | 101.11 |

Round robin sends a third of all requests to the slow backend. The load-aware algorithms fix the p90,
but **not the p99**: the slow backend still passes its health check, so it still gets a few percent of
the traffic.

## What do clients see when a backend is killed?

5,000 req/s on 256 connections, three backends that take 10 ms, and `SIGKILL` for one of them after a
second. Three rounds of about 12,500 requests.

| retries | failed requests per round |
|---|---|
| off | 17, 18, 19 |
| on, `budget_burst` 10 | 0, 0, 0 |
| on, `budget_burst` 100 (default) | 0, 0, 0 |

These are all GET requests. A POST that a dying backend had already received is not repeated, and its
client gets a 502.

## What did not work

**A lock-free round robin.** The mutex in `round_robin` looked like an obvious bottleneck. In a
microbenchmark with 10 cores doing nothing but picking, an atomic counter is about 2.5 times as fast:

| | 3 backends | 100 backends |
|---|---|---|
| smooth weighted, mutex | 170 ns | 1,782 ns |
| atomic counter | 62 ns | 73 ns |
| `p2c`, for reference | 3 ns | 2 ns |

A request costs about 59,000 ns of CPU, so with a few backends the 100 ns saved is 0.2% of it. End to
end, `round_robin` with its lock was no slower than the lock-free `p2c` (77,835 against 74,710 req/s,
medians of three). The atomic version also cannot do smooth weights. It was dropped, and lives on in
`balance_test.go` for comparison. The scan does get slow with 100 backends; `p2c` is the answer there.

**Charging every retry to the budget.** At first a retry after a refused connection cost as much as any
other. With a burst of 10, the failover test then still lost 8, 8 and 10 requests per round, and raising
the burst to 100 hid the problem. But the budget exists to limit load, and a connection that was never
made causes none. Now those retries are free, and nothing is lost even with a burst of 10.

**Profile-guided optimization.** Built with a CPU profile taken under this load, evenkeel used about
2% less CPU per request (58.2 against 59.7 µs, medians of six rounds each). Rounds of the same binary
differed by more than that. Syscalls are the largest item in the profile at 27%, and PGO cannot help
with those. It is not worth a profile in the repository that has to be kept up to date.

**Pooling buffers for large responses.** The pool that more than doubles throughput for 1 KiB
responses does nothing for 1 MiB ones (1.66 ms per request with it, 1.58 ms without). One 32 KiB
allocation disappears next to copying a megabyte. The pool stays because small responses are common.

**Benchmarking on macOS.** The first runs were thrown away. Starts failed at random with `connect:
cannot allocate memory` or hung for a second, even though the backends were idle. The machine has two
network extensions that inspect every new connection. They are the likely cause, though this was not
proven by turning them off. The same tests ran without a single such error in a Linux container, and
the harness now stops if a backend is missing instead of reporting numbers for a broken setup.

## What did work

**Keeping more idle connections.** Go keeps 2 idle connections per host by default. For a proxy, that
means constantly opening new ones:

| `max_idle_per_backend` | req/s | CPU µs/req | p99 ms |
|---|---|---|---|
| 2 (Go's default) | 44,691 / 43,469 | 101.6 / 104.0 | 4.43 / 4.50 |
| 32 | 75,596 / 73,807 | 59.5 / 61.3 | 2.80 / 2.91 |
| 256 (evenkeel's default) | 75,267 / 74,846 | 59.4 / 60.0 | 2.83 / 2.82 |

With 64 clients, 256 is no better than 32. It is the default because it leaves room for more clients.

**A lazier garbage collector, if you have the memory.** Running with the environment variable
`GOGC=400` gave 98,679 instead of 74,710 req/s (medians of three), and peak memory went from 23 to
36 MiB. It is not the default, because the extra memory grows with the live heap, and a balancer that
runs out of memory is worse than one that uses more CPU.

## Method

- The load generator writes requests straight to the socket. An `http.Client` would use about as much
  CPU as the proxy being measured.
- At a fixed rate, latency counts from when a request was due, not from when it was sent. Otherwise a
  stall slows the generator down and hides itself (coordinated omission).
- Overhead rounds are interleaved across targets, so a machine that gets warmer or busier affects all
  of them.
- Each run lasts 2 to 3 seconds. That is enough for these differences, but not to find slow leaks or
  rare pauses.
