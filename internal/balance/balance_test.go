package balance

import (
	"fmt"
	"math"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/paradisehuman/evenkeel/internal/backend"
	"github.com/paradisehuman/evenkeel/internal/config"
)

func backends(weights ...int) []*backend.Backend {
	var out []*backend.Backend
	for i, w := range weights {
		out = append(out, backend.New(&url.URL{Host: string(rune('A' + i))}, w))
	}
	return out
}

func mustNew(t testing.TB, name string) Picker {
	t.Helper()
	p, err := New(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestEveryConfiguredAlgorithmExists(t *testing.T) {
	for _, name := range config.Algorithms {
		p := mustNew(t, name)
		only := backends(1)
		if got := p.Pick("k", only); got != only[0] {
			t.Errorf("%s: did not return the only candidate", name)
		}
	}
	if _, err := New("magic"); err == nil {
		t.Error("New accepted an unknown algorithm")
	}
}

func TestRoundRobinIsSmooth(t *testing.T) {
	p, bs := mustNew(t, "round_robin"), backends(5, 1, 1)
	var got strings.Builder
	for range 14 {
		got.WriteString(p.Pick("", bs).Name)
	}
	if want := "AABACAAAABACAA"; got.String() != want {
		t.Errorf("sequence = %s, want %s", got.String(), want)
	}
}

func TestRoundRobinWhenCandidatesChange(t *testing.T) {
	p, bs := mustNew(t, "round_robin"), backends(1, 1, 1)
	for range 10 {
		p.Pick("", bs)
	}
	count := map[string]int{}
	for range 100 {
		count[p.Pick("", bs[:2]).Name]++
	}
	if count["A"] < 48 || count["A"] > 52 {
		t.Errorf("split after losing a backend = %v, want about 50/50", count)
	}
}

// Every algorithm that promises weights should deliver them. Load is held in
// flight for the load-aware ones, since that is what they react to.
func TestWeightsAreRespected(t *testing.T) {
	const n = 40000
	for _, name := range config.Algorithms {
		p, bs := mustNew(t, name), backends(3, 1)
		heavy := 0
		for i := range n {
			b := p.Pick(fmt.Sprint(i), bs)
			b.Acquire()
			if b == bs[0] {
				heavy++
			}
		}
		if got := float64(heavy) / n; math.Abs(got-0.75) > 0.02 {
			t.Errorf("%s: weight 3 of 4 received %.1f%% of requests, want 75%%", name, got*100)
		}
	}
}

func TestLoadAwareAlgorithmsAvoidBusyBackend(t *testing.T) {
	for _, name := range []string{"least_conn", "p2c"} {
		p, bs := mustNew(t, name), backends(1, 1, 1)
		for range 10 {
			bs[0].Acquire()
		}
		for range 1000 {
			if p.Pick("", bs) == bs[0] {
				t.Errorf("%s chose the busy backend", name)
				break
			}
		}
	}
}

func TestIdleTiesAreSpread(t *testing.T) {
	for _, name := range []string{"least_conn", "p2c"} {
		p, bs := mustNew(t, name), backends(1, 1, 1, 1)
		count := map[string]int{}
		for range 4000 {
			count[p.Pick("", bs).Name]++
		}
		for _, b := range bs {
			if c := count[b.Name]; c < 800 || c > 1200 {
				t.Errorf("%s: %s got %d of 4000 idle requests, want about 1000", name, b.Name, c)
			}
		}
	}
}

func TestIPHashMovesOnlyTheLostClients(t *testing.T) {
	p, bs := mustNew(t, "ip_hash"), backends(1, 1, 1, 1)
	without := bs[:3]
	moved := 0
	for i := range 10000 {
		key := fmt.Sprintf("10.0.%d.%d", i/256, i%256)
		before, after := p.Pick(key, bs), p.Pick(key, without)
		if before != p.Pick(key, bs) {
			t.Fatal("the same client got two different backends")
		}
		if before == bs[3] {
			moved++
		} else if before != after {
			t.Fatalf("%s moved from %s to %s though %s is still up", key, before.Name, after.Name, before.Name)
		}
	}
	if moved < 2200 || moved > 2800 {
		t.Errorf("the lost backend had %d of 10000 clients, want about 2500", moved)
	}
}

// Two balancers side by side, or one before and after a restart, have to send
// a client to the same place.
func TestIPHashAgreesAcrossProcesses(t *testing.T) {
	a, b, bs := mustNew(t, "ip_hash"), mustNew(t, "ip_hash"), backends(1, 1, 1, 1)
	for i := range 100 {
		key := fmt.Sprintf("10.0.0.%d", i)
		if x, y := a.Pick(key, bs), b.Pick(key, bs); x != y {
			t.Fatalf("%s goes to %s on one balancer and %s on another", key, x.Name, y.Name)
		}
	}
}

func BenchmarkPick(b *testing.B) {
	for _, n := range []int{3, 100} {
		weights := make([]int, n)
		for i := range weights {
			weights[i] = 1
		}
		for _, name := range config.Algorithms {
			b.Run(fmt.Sprintf("%s/%d", name, n), func(b *testing.B) {
				p, bs := mustNew(b, name), backends(weights...)
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						p.Pick("203.0.113.7", bs)
					}
				})
			})
		}
		// The lock-free round robin that was tried and dropped. It is kept
		// here so the comparison in docs/benchmarks.md can be repeated.
		b.Run(fmt.Sprintf("atomic_round_robin/%d", n), func(b *testing.B) {
			bs := backends(weights...)
			var next atomic.Uint64
			b.RunParallel(func(pb *testing.PB) {
				var b *backend.Backend
				for pb.Next() {
					b = bs[next.Add(1)%uint64(len(bs))]
				}
				runtime.KeepAlive(b)
			})
		})
	}
}
