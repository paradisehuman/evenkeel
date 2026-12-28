// Package balance holds the algorithms that choose a backend for a request.
package balance

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sync"

	"github.com/paradisehuman/evenkeel/internal/backend"
)

// Picker chooses one of the candidates. Candidates is never empty, and may
// differ between calls as backends come and go. Key identifies the client;
// only ip_hash uses it. Pickers are safe for concurrent use.
type Picker interface {
	Pick(key string, candidates []*backend.Backend) *backend.Backend
}

// New returns the picker with the given configuration name.
func New(algorithm string) (Picker, error) {
	switch algorithm {
	case "round_robin":
		return &RoundRobin{current: map[*backend.Backend]int{}}, nil
	case "least_conn":
		return LeastConn{}, nil
	case "p2c":
		return P2C{}, nil
	case "ip_hash":
		return IPHash{}, nil
	}
	return nil, fmt.Errorf("unknown algorithm %q", algorithm)
}

// RoundRobin is the smooth weighted round robin used by nginx. Weights 5,1,1
// give A A B A C A A rather than A A A A A B C, so a heavy backend does not
// receive its share as a burst.
type RoundRobin struct {
	mu      sync.Mutex
	current map[*backend.Backend]int
}

// Pick implements Picker.
func (r *RoundRobin) Pick(_ string, candidates []*backend.Backend) *backend.Backend {
	if len(candidates) == 1 {
		return candidates[0]
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var best *backend.Backend
	total, bestCurrent := 0, 0
	for _, b := range candidates {
		cur := r.current[b] + b.Weight
		r.current[b] = cur
		total += b.Weight
		if best == nil || cur > bestCurrent {
			best, bestCurrent = b, cur
		}
	}
	r.current[best] = bestCurrent - total
	return best
}

// LeastConn scans every candidate for the lowest load.
type LeastConn struct{}

// Pick implements Picker.
func (LeastConn) Pick(_ string, candidates []*backend.Backend) *backend.Backend {
	// Start at a random place, so that ties (the normal case at low load) do
	// not all go to the first backend in the list.
	start := rand.IntN(len(candidates))
	best := candidates[start]
	for i := 1; i < len(candidates); i++ {
		if b := candidates[(start+i)%len(candidates)]; lessLoaded(b, best) {
			best = b
		}
	}
	return best
}

// P2C is "power of two choices": look at two random candidates and take the
// less loaded one. It costs the same for any number of backends, and because
// concurrent requests look at different pairs they do not all rush to the
// same momentarily idle backend.
type P2C struct{}

// Pick implements Picker.
func (P2C) Pick(_ string, candidates []*backend.Backend) *backend.Backend {
	n := len(candidates)
	if n == 1 {
		return candidates[0]
	}
	i := rand.IntN(n)
	j := rand.IntN(n - 1)
	if j >= i {
		j++
	}
	if lessLoaded(candidates[j], candidates[i]) {
		return candidates[j]
	}
	return candidates[i]
}

// lessLoaded compares (inflight+1)/weight without dividing. The +1 counts the
// request being placed, so weights still matter when both are idle.
func lessLoaded(a, b *backend.Backend) bool {
	return (a.Inflight()+1)*int64(b.Weight) < (b.Inflight()+1)*int64(a.Weight)
}

// IPHash keeps each client on one backend with weighted rendezvous hashing.
// When a backend leaves, only its own clients move, and they come back when
// it does. There is no ring to build or keep in memory.
type IPHash struct{}

// Pick implements Picker.
func (IPHash) Pick(key string, candidates []*backend.Backend) *backend.Backend {
	var best *backend.Backend
	var bestScore float64
	for _, b := range candidates {
		// Map the hash to a uniform value inside (0, 1).
		u := (float64(hash(b.Name, key)>>11) + 0.5) / (1 << 53)
		if score := -float64(b.Weight) / math.Log(u); best == nil || score > bestScore {
			best, bestScore = b, score
		}
	}
	return best
}

// hash is FNV-1a over both strings, followed by the splitmix64 finalizer
// because FNV alone mixes the last bytes poorly. It has no random seed, so
// every evenkeel process maps clients in the same way.
func hash(name, key string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(name) {
		h = (h ^ uint64(name[i])) * 1099511628211
	}
	h *= 1099511628211 // a zero byte between the two
	for i := range len(key) {
		h = (h ^ uint64(key[i])) * 1099511628211
	}
	h = (h ^ h>>30) * 0xbf58476d1ce4e5b9
	h = (h ^ h>>27) * 0x94d049bb133111eb
	return h ^ h>>31
}
