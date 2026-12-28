package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseAppliesDefaults(t *testing.T) {
	c, err := Parse(strings.NewReader(`{
		"backends": [{"url": "http://a:1"}, {"url": "http://b:1", "weight": 3}],
		"health_check": {"interval": "500ms"}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Algorithm != "p2c" {
		t.Errorf("Algorithm = %q, want the p2c default", c.Algorithm)
	}
	if got := c.HealthCheck.Interval.D(); got != 500*time.Millisecond {
		t.Errorf("Interval = %v, want 500ms", got)
	}
	if got := c.HealthCheck.Timeout.D(); got != time.Second {
		t.Errorf("Timeout = %v: setting one health_check key must keep the other defaults", got)
	}
	if c.Backends[0].Weight != 1 || c.Backends[1].Weight != 3 {
		t.Errorf("weights = %d, %d, want 1, 3", c.Backends[0].Weight, c.Backends[1].Weight)
	}
}

func TestParseRejects(t *testing.T) {
	const ok = `"backends": [{"url": "http://a:1"}]`
	tests := map[string]struct{ in, want string }{
		"no backends":        {`{}`, "at least one is required"},
		"unknown key":        {`{` + ok + `, "algoritm": "p2c"}`, "unknown field"},
		"unknown algorithm":  {`{` + ok + `, "algorithm": "magic"}`, "not one of"},
		"numeric duration":   {`{` + ok + `, "shutdown_timeout": 5}`, "duration must be a string"},
		"bad scheme":         {`{"backends": [{"url": "ftp://a"}]}`, "must start with http"},
		"scheme missing":     {`{"backends": [{"url": "a:80"}]}`, "must start with http"},
		"path in url":        {`{"backends": [{"url": "http://a/api"}]}`, "must be only scheme"},
		"duplicate":          {`{"backends": [{"url": "http://a"}, {"url": "http://a/"}]}`, "listed twice"},
		"negative weight":    {`{"backends": [{"url": "http://a", "weight": -1}]}`, "from 1 to 1000"},
		"zero attempts":      {`{` + ok + `, "retry": {"max_attempts": 0}}`, "max_attempts"},
		"trailing data":      {`{` + ok + `} {}`, "unexpected data"},
		"ejection durations": {`{` + ok + `, "ejection": {"base_duration": "2m"}}`, "at least base_duration"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(tt.in))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want one containing %q", err, tt.want)
			}
		})
	}
}

func TestValidateReportsEveryProblem(t *testing.T) {
	_, err := Parse(strings.NewReader(`{"listen": "", "algorithm": "magic"}`))
	if err == nil {
		t.Fatal("want an error")
	}
	for _, want := range []string{"listen:", "algorithm:", "backends:"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}
