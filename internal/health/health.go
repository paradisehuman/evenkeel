// Package health actively probes backends and reports state changes to a pool.
package health

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/paradisehuman/evenkeel/internal/backend"
)

// Options configures a Checker.
type Options struct {
	Path               string
	Interval           time.Duration
	Timeout            time.Duration
	HealthyThreshold   int
	UnhealthyThreshold int
	// OnResult, if set, is called after every probe. err is nil on success.
	OnResult func(b *backend.Backend, err error)
}

// Checker probes every backend in a pool on its own schedule.
type Checker struct {
	pool   *backend.Pool
	opts   Options
	client *http.Client
	wg     sync.WaitGroup
}

// New returns a checker. Call Start to begin probing.
func New(pool *backend.Pool, opts Options) *Checker {
	if opts.OnResult == nil {
		opts.OnResult = func(*backend.Backend, error) {}
	}
	return &Checker{
		pool: pool,
		opts: opts,
		client: &http.Client{
			// A new connection every time: a backend that can no longer
			// accept connections must not pass on an old one.
			Transport: &http.Transport{DisableKeepAlives: true},
			// A redirect says nothing about the health of this backend.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Start probes every backend once, waits for the answers so that the pool is
// accurate before traffic arrives, then keeps probing until ctx is done.
func (c *Checker) Start(ctx context.Context) {
	var first sync.WaitGroup
	for _, b := range c.pool.All() {
		first.Add(1)
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.run(ctx, b, first.Done)
		}()
	}
	first.Wait()
}

// Wait blocks until probing has stopped, after ctx is done.
func (c *Checker) Wait() { c.wg.Wait() }

func (c *Checker) run(ctx context.Context, b *backend.Backend, firstDone func()) {
	// The first result counts at once. There is no history to protect yet.
	healthy := c.probe(ctx, b) == nil
	c.pool.SetHealthy(b, healthy)
	firstDone()

	// Spread the probes out so that many balancers started together do not
	// hit a backend in step.
	if !sleep(ctx, rand.N(c.opts.Interval)) {
		return
	}
	everHealthy := healthy
	streak := 0 // results in a row that disagree with the current state
	for {
		ok := c.probe(ctx, b) == nil
		if ctx.Err() != nil {
			return
		}
		if ok == healthy {
			streak = 0
		} else {
			streak++
			need := c.opts.UnhealthyThreshold
			if ok {
				need = c.opts.HealthyThreshold
				if !everHealthy { // still starting, so there is no flapping to damp
					need = 1
				}
			}
			if streak >= need {
				healthy, streak = ok, 0
				everHealthy = true
				c.pool.SetHealthy(b, healthy)
			}
		}
		if !sleep(ctx, c.opts.Interval) {
			return
		}
	}
}

func (c *Checker) probe(ctx context.Context, b *backend.Backend) error {
	err := c.get(ctx, b)
	if ctx.Err() == nil { // not a real result if we are shutting down
		c.opts.OnResult(b, err)
	}
	return err
}

func (c *Checker) get(ctx context.Context, b *backend.Backend) error {
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.URL.Scheme+"://"+b.URL.Host+c.opts.Path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "evenkeel-health-check")
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	// Headers alone can come from a server that then hangs, so the body has
	// to finish within the timeout too. A huge one is cut short.
	_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return err
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
