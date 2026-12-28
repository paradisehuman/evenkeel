// Command bench measures evenkeel. The backends, the balancer and the load
// generator are separate processes, as they would be in real use.
//
//	go run ./bench overhead   cost compared to no proxy and a minimal one
//	go run ./bench slow       algorithms when one backend is slow
//	go run ./bench failover   errors seen when a backend is killed
//	go run ./bench idle       effect of the idle connection limit
//	go run ./bench tune       GC setting, and the lock in round_robin
//
// Set EVENKEEL to the path of a built binary to skip building one.
// bench/linux.sh runs all of this in a Linux container.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/paradisehuman/evenkeel/internal/app"
	"github.com/paradisehuman/evenkeel/internal/config"
)

func main() {
	log.SetFlags(0)
	args := os.Args[1:]
	if len(args) == 0 {
		args = []string{"help"}
	}
	switch args[0] {
	case "backend": // backend ADDR DELAY
		serveBackend(args[1], args[2])
	case "baseline": // baseline ADDR POOLED BACKEND...
		serveBaseline(args[1], args[2] == "true", args[3:])
	case "load": // load ADDR CONNS RATE DURATION
		runLoad(args[1:])
	case "overhead":
		withLab(overhead)
	case "slow":
		withLab(slow)
	case "failover":
		withLab(failover)
	case "idle":
		withLab(idle)
	case "tune":
		withLab(tune)
	default:
		log.Fatal("usage: go run ./bench overhead|slow|failover|idle|tune")
	}
}

func serveBackend(addr, delay string) {
	d, err := time.ParseDuration(delay)
	if err != nil {
		log.Fatal(err)
	}
	body := []byte(strings.Repeat("x", 1024))
	log.Fatal(http.ListenAndServe(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if d > 0 && r.URL.Path != "/healthz" {
			time.Sleep(d)
		}
		_, _ = w.Write(body)
	})))
}

// serveBaseline is the least a Go proxy can do: ReverseProxy and a random
// backend. The gap between it and evenkeel is what the features cost. With
// pooled it reuses its copy buffers, which ReverseProxy does not by default.
func serveBaseline(addr string, pooled bool, backends []string) {
	tr := &http.Transport{MaxIdleConnsPerHost: 256, DisableCompression: true}
	rp := &httputil.ReverseProxy{Transport: tr, Rewrite: func(pr *httputil.ProxyRequest) {
		pr.SetURL(&url.URL{Scheme: "http", Host: backends[time.Now().UnixNano()/1000%int64(len(backends))]})
	}}
	if pooled {
		rp.BufferPool = &bufferPool{sync.Pool{New: func() any { return new([32 << 10]byte) }}}
	}
	log.Fatal(http.ListenAndServe(addr, rp))
}

type bufferPool struct{ sync.Pool }

func (p *bufferPool) Get() []byte  { return p.Pool.Get().(*[32 << 10]byte)[:] }
func (p *bufferPool) Put(b []byte) { p.Pool.Put((*[32 << 10]byte)(b)) }

// lab starts and stops the processes of a scenario.
type lab struct{ dir, self, evenkeelPath string }

func withLab(f func(*lab)) {
	dir, err := os.MkdirTemp("", "evenkeel-bench")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	self, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	path := os.Getenv("EVENKEEL")
	if path == "" {
		path = filepath.Join(dir, "evenkeel")
		if out, err := exec.Command("go", "build", "-o", path, "./cmd/evenkeel").CombinedOutput(); err != nil {
			log.Fatalf("building evenkeel: %v\n%s", err, out)
		}
	}
	fmt.Printf("%s/%s, %s, %d CPUs\n\n", runtime.GOOS, runtime.GOARCH, runtime.Version(), runtime.NumCPU())
	f(&lab{dir, self, path})
}

type process struct {
	addr string
	cmd  *exec.Cmd
}

func (l *lab) spawn(addr, name string, args ...string) *process {
	cmd := exec.Command(name, args...)
	if err := cmd.Start(); err != nil {
		log.Fatal(err)
	}
	for range 500 {
		if c, err := net.Dial("tcp", addr); err == nil {
			c.Close()
			return &process{addr, cmd}
		}
		time.Sleep(10 * time.Millisecond)
	}
	log.Fatalf("%s did not start", name)
	return nil
}

// stop kills the process and returns the CPU time it used.
func (p *process) stop() time.Duration {
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	_ = p.cmd.Wait()
	return p.cmd.ProcessState.UserTime() + p.cmd.ProcessState.SystemTime()
}

func freeAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func (l *lab) backends(delays ...string) []*process {
	var out []*process
	for _, d := range delays {
		addr := freeAddr()
		out = append(out, l.spawn(addr, l.self, "backend", addr, d))
	}
	return out
}

func (l *lab) evenkeel(backends []*process, change func(*config.Config)) *process {
	cfg := config.Default()
	cfg.Listen, cfg.AdminListen = freeAddr(), freeAddr()
	for _, b := range backends {
		cfg.Backends = append(cfg.Backends, config.Backend{URL: "http://" + b.addr, Weight: 1})
	}
	if change != nil {
		change(&cfg)
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		log.Fatal(err)
	}
	path := filepath.Join(l.dir, "config.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		log.Fatal(err)
	}
	p := l.spawn(cfg.Listen, l.evenkeelPath, "-config", path)
	// A run with a backend missing would measure something else.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if available(cfg.AdminListen) == len(backends) {
			return p
		}
		if time.Now().After(deadline) {
			log.Fatal("evenkeel does not have every backend in rotation")
		}
	}
}

func available(admin string) int {
	resp, err := http.Get("http://" + admin + "/status")
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	var s app.Status
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return 0
	}
	n := 0
	for _, b := range s.Backends {
		if b.State == "up" {
			n++
		}
	}
	return n
}

// load runs the generator. Rate 0 means as fast as the connections allow.
func (l *lab) load(addr string, conns, rate int, d time.Duration) result {
	out, err := exec.Command(l.self, "load", addr, strconv.Itoa(conns), strconv.Itoa(rate), d.String()).Output()
	if err != nil {
		log.Fatalf("load: %v", err)
	}
	var r result
	if err := json.Unmarshal(out, &r); err != nil {
		log.Fatal(err)
	}
	return r
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2f", float64(d)/1e6) }

func overhead(l *lab) {
	const rounds, conns, rate, d = 3, 64, 10000, 2 * time.Second
	bs := l.backends("0s", "0s", "0s")
	baseline := func(pooled string) func() *process {
		return func() *process {
			addr := freeAddr()
			return l.spawn(addr, l.self, "baseline", addr, pooled, bs[0].addr, bs[1].addr, bs[2].addr)
		}
	}
	targets := []struct {
		name  string
		start func() *process // nil for no proxy
	}{
		{"direct", nil},
		{"minimal ReverseProxy", baseline("false")},
		{"same, with a buffer pool", baseline("true")},
		{"evenkeel", func() *process { return l.evenkeel(bs, nil) }},
	}
	type row struct{ rps, cpu, p50, p99 []float64 }
	rows := make([]row, len(targets))
	// Rounds are interleaved, so that a machine getting warmer or busier
	// affects every target alike.
	for range rounds {
		for i, t := range targets {
			run := func(rate int) (result, time.Duration) {
				if t.start == nil {
					return l.load(bs[0].addr, conns, rate, d), 0
				}
				p := t.start()
				r := l.load(p.addr, conns, rate, d)
				return r, p.stop()
			}
			r, cpu := run(0)
			rows[i].rps = append(rows[i].rps, r.RPS)
			rows[i].cpu = append(rows[i].cpu, float64(cpu.Microseconds())/float64(r.Requests))
			errs := r.Errors
			r, _ = run(rate)
			if errs += r.Errors; errs > 0 {
				log.Fatalf("%s: %d errors, so this run is not valid", t.name, errs)
			}
			rows[i].p50 = append(rows[i].p50, float64(r.P50)/1e6)
			rows[i].p99 = append(rows[i].p99, float64(r.P99)/1e6)
		}
	}
	for _, b := range bs {
		b.stop()
	}
	fmt.Printf("%d connections, 1 KiB responses, %d rounds of %v: median (min to max)\n\n", conns, rounds, d)
	fmt.Printf("| target | max req/s | CPU µs/req | p50 ms at %d req/s | p99 ms at %d req/s |\n|---|---|---|---|---|\n", rate, rate)
	show := func(format string, v []float64) string {
		slices.Sort(v)
		return fmt.Sprintf(format+" ("+format+" to "+format+")", v[len(v)/2], v[0], v[len(v)-1])
	}
	for i, t := range targets {
		r := rows[i]
		cpu := "-"
		if t.start != nil {
			cpu = show("%.1f", r.cpu)
		}
		fmt.Printf("| %s | %s | %s | %s | %s |\n", t.name, show("%.0f", r.rps), cpu, show("%.3f", r.p50), show("%.3f", r.p99))
	}
}

func slow(l *lab) {
	const conns, rate, d = 512, 2000, 3 * time.Second
	bs := l.backends("5ms", "5ms", "100ms")
	fmt.Printf("%d req/s, backends take 5, 5 and 100 ms, %v each\n\n", rate, d)
	fmt.Print("| algorithm | round | p50 ms | p90 ms | p99 ms | max ms | errors |\n|---|---|---|---|---|---|---|\n")
	for round := range 2 {
		for _, a := range []string{"round_robin", "least_conn", "p2c"} {
			p := l.evenkeel(bs, func(c *config.Config) { c.Algorithm = a })
			r := l.load(p.addr, conns, rate, d)
			p.stop()
			fmt.Printf("| %s | %d | %s | %s | %s | %s | %d |\n", a, round+1, ms(r.P50), ms(r.P90), ms(r.P99), ms(r.Max), r.Errors)
		}
	}
	for _, b := range bs {
		b.stop()
	}
}

func failover(l *lab) {
	const conns, rate, d, rounds = 256, 5000, 2500 * time.Millisecond, 3
	fmt.Printf("%d req/s on %d connections, one of 3 backends (10 ms) killed after 1 s\n\n", rate, conns)
	fmt.Print("| retries | requests | failed in each round |\n|---|---|---|\n")
	for _, v := range []struct {
		name  string
		retry config.Retry
	}{
		{"off", config.Retry{MaxAttempts: 1}},
		{"on, burst 10", config.Retry{MaxAttempts: 3, BudgetRatio: 0.2, BudgetBurst: 10}},
		{"on, burst 100 (default)", config.Default().Retry},
	} {
		var failed []string
		total := 0
		for range rounds {
			bs := l.backends("10ms", "10ms", "10ms")
			p := l.evenkeel(bs, func(c *config.Config) { c.Retry = v.retry })
			killed := make(chan struct{})
			time.AfterFunc(time.Second, func() { bs[1].stop(); close(killed) })
			r := l.load(p.addr, conns, rate, d)
			<-killed
			p.stop()
			bs[0].stop()
			bs[2].stop()
			failed = append(failed, strconv.Itoa(r.Errors))
			total += r.Requests
		}
		fmt.Printf("| %s | %d | %s |\n", v.name, total, strings.Join(failed, ", "))
	}
}

func idle(l *lab) {
	const conns, d = 64, 3 * time.Second
	bs := l.backends("0s", "0s", "0s")
	fmt.Printf("%d connections, %v each\n\n", conns, d)
	fmt.Print("| max_idle_per_backend | round | req/s | p50 ms | p99 ms | CPU µs/req | errors |\n|---|---|---|---|---|---|---|\n")
	for round := range 2 {
		for _, n := range []int{256, 32, 2} {
			p := l.evenkeel(bs, func(c *config.Config) { c.Transport.MaxIdlePerBackend = n })
			r := l.load(p.addr, conns, 0, d)
			cpu := p.stop()
			fmt.Printf("| %d | %d | %.0f | %s | %s | %.1f | %d |\n", n, round+1, r.RPS, ms(r.P50), ms(r.P99),
				float64(cpu.Microseconds())/float64(r.Requests), r.Errors)
		}
	}
	for _, b := range bs {
		b.stop()
	}
}

func tune(l *lab) {
	const conns, d = 64, 2 * time.Second
	bs := l.backends("0s", "0s", "0s")
	fmt.Printf("%d connections, %v each\n\n", conns, d)
	fmt.Print("| variant | round | req/s | p99 ms | CPU µs/req | peak memory MiB |\n|---|---|---|---|---|---|\n")
	for round := range 3 {
		for _, v := range []struct{ name, algorithm, gogc string }{
			{"default (p2c, GOGC=100)", "p2c", "100"},
			{"round_robin, takes a lock", "round_robin", "100"},
			{"GOGC=400", "p2c", "400"},
		} {
			os.Setenv("GOGC", v.gogc)
			p := l.evenkeel(bs, func(c *config.Config) { c.Algorithm = v.algorithm })
			os.Unsetenv("GOGC")
			r := l.load(p.addr, conns, 0, d)
			cpu := p.stop()
			rss := float64(p.cmd.ProcessState.SysUsage().(*syscall.Rusage).Maxrss)
			if runtime.GOOS == "linux" {
				rss *= 1024 // kilobytes there, bytes on macOS
			}
			fmt.Printf("| %s | %d | %.0f | %s | %.1f | %.0f |\n", v.name, round+1, r.RPS, ms(r.P99),
				float64(cpu.Microseconds())/float64(r.Requests), rss/(1<<20))
		}
	}
	for _, b := range bs {
		b.stop()
	}
}
