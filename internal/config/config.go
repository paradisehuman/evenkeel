// Package config loads and validates the JSON configuration file.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// Algorithms lists every accepted value for Config.Algorithm.
var Algorithms = []string{"round_robin", "least_conn", "p2c", "ip_hash"}

// Config is the complete configuration of one evenkeel process.
type Config struct {
	Listen      string      `json:"listen"`
	AdminListen string      `json:"admin_listen"`
	Algorithm   string      `json:"algorithm"`
	Backends    []Backend   `json:"backends"`
	HealthCheck HealthCheck `json:"health_check"`
	Ejection    Ejection    `json:"ejection"`
	Retry       Retry       `json:"retry"`
	Transport   Transport   `json:"transport"`
	// ShutdownTimeout bounds how long in-flight requests may take to drain.
	ShutdownTimeout Duration `json:"shutdown_timeout"`
}

// Backend is one upstream server.
type Backend struct {
	URL    string `json:"url"`
	Weight int    `json:"weight"`
}

// HealthCheck configures active probing.
type HealthCheck struct {
	Path               string   `json:"path"`
	Interval           Duration `json:"interval"`
	Timeout            Duration `json:"timeout"`
	HealthyThreshold   int      `json:"healthy_threshold"`
	UnhealthyThreshold int      `json:"unhealthy_threshold"`
}

// Ejection configures passive outlier detection on live traffic.
type Ejection struct {
	// ConsecutiveFailures that eject a backend. Zero disables ejection.
	ConsecutiveFailures int      `json:"consecutive_failures"`
	BaseDuration        Duration `json:"base_duration"`
	MaxDuration         Duration `json:"max_duration"`
}

// Retry configures how failed attempts move to another backend.
type Retry struct {
	// MaxAttempts counts the first try, so 1 disables retries.
	MaxAttempts int `json:"max_attempts"`
	// BudgetRatio is how many retries each request earns.
	BudgetRatio float64 `json:"budget_ratio"`
	// BudgetBurst is how many retries can be saved up.
	BudgetBurst int `json:"budget_burst"`
}

// Transport configures connections to the backends.
type Transport struct {
	DialTimeout           Duration `json:"dial_timeout"`
	ResponseHeaderTimeout Duration `json:"response_header_timeout"`
	IdleConnTimeout       Duration `json:"idle_conn_timeout"`
	MaxIdlePerBackend     int      `json:"max_idle_per_backend"`
}

// Duration is a time.Duration written as a string such as "1.5s" in JSON.
type Duration time.Duration

// D converts to the standard library type.
func (d Duration) D() time.Duration { return time.Duration(d) }

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.D().String()) }

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"2s\", got %s", b)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Default returns the configuration that a file is applied on top of.
func Default() Config {
	return Config{
		Listen:      ":8080",
		AdminListen: "127.0.0.1:9090",
		Algorithm:   "p2c",
		HealthCheck: HealthCheck{
			Path:               "/healthz",
			Interval:           Duration(2 * time.Second),
			Timeout:            Duration(time.Second),
			HealthyThreshold:   2,
			UnhealthyThreshold: 3,
		},
		Ejection: Ejection{
			ConsecutiveFailures: 5,
			BaseDuration:        Duration(5 * time.Second),
			MaxDuration:         Duration(time.Minute),
		},
		Retry: Retry{MaxAttempts: 3, BudgetRatio: 0.2, BudgetBurst: 100},
		Transport: Transport{
			DialTimeout:           Duration(time.Second),
			ResponseHeaderTimeout: Duration(30 * time.Second),
			IdleConnTimeout:       Duration(90 * time.Second),
			MaxIdlePerBackend:     256,
		},
		ShutdownTimeout: Duration(15 * time.Second),
	}
}

// Load reads and validates the file at path.
func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	c, err := Parse(f)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse reads JSON on top of the defaults. Unknown keys are errors, so a typo
// cannot silently leave a default in place.
func Parse(r io.Reader) (Config, error) {
	c := Default()
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return Config{}, errors.New("unexpected data after the config object")
	}
	for i := range c.Backends {
		if c.Backends[i].Weight == 0 {
			c.Backends[i].Weight = 1
		}
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

// Validate reports every problem at once instead of stopping at the first.
func (c Config) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}

	check(c.Listen != "", "listen: must not be empty")
	check(slices.Contains(Algorithms, c.Algorithm),
		"algorithm: %q is not one of %s", c.Algorithm, strings.Join(Algorithms, ", "))
	check(len(c.Backends) > 0, "backends: at least one is required")

	seen := map[string]bool{}
	for i, b := range c.Backends {
		u, err := url.Parse(b.URL)
		switch {
		case err != nil:
			check(false, "backends[%d].url: %v", i, err)
		case u.Scheme != "http" && u.Scheme != "https":
			check(false, "backends[%d].url: %q must start with http:// or https://", i, b.URL)
		case u.Host == "":
			check(false, "backends[%d].url: %q has no host", i, b.URL)
		case strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.User != nil || u.Fragment != "":
			check(false, "backends[%d].url: must be only scheme://host:port", i)
		case seen[u.Scheme+u.Host]:
			check(false, "backends[%d].url: %q is listed twice", i, b.URL)
		default:
			seen[u.Scheme+u.Host] = true
		}
		check(b.Weight >= 1 && b.Weight <= 1000, "backends[%d].weight: must be from 1 to 1000", i)
	}

	h := c.HealthCheck
	check(strings.HasPrefix(h.Path, "/"), "health_check.path: must start with /")
	check(h.Interval > 0, "health_check.interval: must be positive")
	check(h.Timeout > 0, "health_check.timeout: must be positive")
	check(h.HealthyThreshold >= 1, "health_check.healthy_threshold: must be at least 1")
	check(h.UnhealthyThreshold >= 1, "health_check.unhealthy_threshold: must be at least 1")

	e := c.Ejection
	check(e.ConsecutiveFailures >= 0, "ejection.consecutive_failures: must not be negative")
	if e.ConsecutiveFailures > 0 {
		check(e.BaseDuration > 0, "ejection.base_duration: must be positive")
		check(e.MaxDuration >= e.BaseDuration, "ejection.max_duration: must be at least base_duration")
	}

	check(c.Retry.MaxAttempts >= 1, "retry.max_attempts: must be at least 1")
	check(c.Retry.BudgetRatio >= 0 && c.Retry.BudgetRatio <= 1, "retry.budget_ratio: must be from 0 to 1")
	check(c.Retry.BudgetBurst >= 0, "retry.budget_burst: must not be negative")

	t := c.Transport
	check(t.DialTimeout > 0, "transport.dial_timeout: must be positive")
	check(t.ResponseHeaderTimeout >= 0, "transport.response_header_timeout: must not be negative")
	check(t.IdleConnTimeout >= 0, "transport.idle_conn_timeout: must not be negative")
	check(t.MaxIdlePerBackend >= 1, "transport.max_idle_per_backend: must be at least 1")
	check(c.ShutdownTimeout > 0, "shutdown_timeout: must be positive")

	return errors.Join(errs...)
}
