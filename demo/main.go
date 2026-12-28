// Command demo runs evenkeel with three small backends and steady traffic,
// then breaks things: one backend is killed and revived, another turns slow.
//
//	go run ./demo
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"time"

	"github.com/paradisehuman/evenkeel/internal/app"
	"github.com/paradisehuman/evenkeel/internal/config"
)

const (
	workers = 24
	frame   = 200 * time.Millisecond
	window  = 5 // frames that the traffic column averages over
)

// server is a backend that can be killed, revived and slowed down.
type server struct {
	addr  string
	delay atomic.Int64
	srv   *http.Server
}

func (s *server) start() error {
	addr := s.addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.addr = l.Addr().String()
	s.srv = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			time.Sleep(time.Duration(s.delay.Load()))
		}
		_, _ = io.WriteString(w, "hello\n")
	})}
	go func() { _ = s.srv.Serve(l) }()
	return nil
}

// kill drops the listener and every open connection, as a crash would.
func (s *server) kill() { _ = s.srv.Close() }

func main() {
	log.SetFlags(0)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	cfg := config.Default()
	cfg.Listen, cfg.AdminListen = "127.0.0.1:0", "127.0.0.1:0"
	cfg.HealthCheck.Interval = config.Duration(500 * time.Millisecond)
	servers := make([]*server, 3)
	for i := range servers {
		servers[i] = &server{}
		servers[i].delay.Store(int64(8 * time.Millisecond))
		if err := servers[i].start(); err != nil {
			log.Fatal(err)
		}
		cfg.Backends = append(cfg.Backends, config.Backend{URL: "http://" + servers[i].addr, Weight: 1})
	}

	addrs := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(public, admin net.Addr) {
			addrs <- [2]string{"http://" + public.String(), "http://" + admin.String()}
		})
	}()
	var public, admin string
	select {
	case a := <-addrs:
		public, admin = a[0], a[1]
	case err := <-done:
		log.Fatal(err)
	}

	var sent, failed atomic.Int64
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: workers}}
	for range workers {
		go func() {
			for ctx.Err() == nil {
				resp, err := client.Get(public)
				if ctx.Err() != nil {
					return
				}
				sent.Add(1)
				if err != nil {
					failed.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					failed.Add(1)
				}
			}
		}()
	}

	steps := []struct {
		at   time.Duration
		text string
		do   func()
	}{
		{0, "all three backends up", func() {}},
		{3 * time.Second, "killed backend 2", servers[1].kill},
		{8 * time.Second, "restarted backend 2", func() {
			if err := servers[1].start(); err != nil {
				log.Fatal(err)
			}
		}},
		{12 * time.Second, "backend 3 is now 10x slower", func() { servers[2].delay.Store(int64(80 * time.Millisecond)) }},
	}
	const end = 16 * time.Second

	start := time.Now()
	var events []string
	var history []app.Status
	fmt.Print("\x1b[2J")
	for tick := time.NewTicker(frame); ; <-tick.C {
		elapsed := time.Since(start)
		if elapsed > end || ctx.Err() != nil {
			break
		}
		for len(steps) > 0 && elapsed >= steps[0].at {
			steps[0].do()
			events = append(events, fmt.Sprintf("%4.1fs  %s", elapsed.Seconds(), steps[0].text))
			steps = steps[1:]
		}
		s, err := status(admin)
		if err != nil {
			break
		}
		history = append(history, s)
		if len(history) > window+1 {
			history = history[1:]
		}
		fmt.Print(render(history, events, sent.Load(), failed.Load()))
	}
	stop()
	<-done
	fmt.Println()
}

func status(admin string) (app.Status, error) {
	var s app.Status
	resp, err := http.Get(admin + "/status")
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

func render(history []app.Status, events []string, sent, failed int64) string {
	const reset, bold, dim, red, green, cyan = "\x1b[0m", "\x1b[1m", "\x1b[2m", "\x1b[31m", "\x1b[32m", "\x1b[36m"
	old, now := history[0], history[len(history)-1]
	seconds := (time.Duration(max(1, len(history)-1)) * frame).Seconds()

	var b strings.Builder
	b.WriteString("\x1b[H") // home; every line below also clears its tail
	line := func(format string, args ...any) {
		fmt.Fprintf(&b, format+"\x1b[K\n", args...)
	}
	line("%sevenkeel%s  %d clients, algorithm %s", bold, reset, workers, now.Algorithm)
	line("")
	line("%s  backend  state  in flight   req/s%s", dim, reset)
	for i, s := range now.Backends {
		rate := float64(s.Attempts-old.Backends[i].Attempts) / seconds
		color, state := green, s.State
		if state != "up" {
			color = red
		}
		line("  %-7d  %s%-7s%s  %7d  %6.0f  %s%s%s", i+1, color, state, reset,
			s.Inflight, rate, cyan, strings.Repeat("█", int(rate/60)), reset)
	}
	line("")
	color := green
	if failed > 0 {
		color = red
	}
	line("  requests %s%-7d%s failed %s%s%-5d%s retried %s%d%s",
		bold, sent, reset, bold, color, failed, reset, bold, now.Retries, reset)
	line("")
	for _, e := range events {
		line("  %s%s%s", dim, e, reset)
	}
	b.WriteString("\x1b[J")
	return b.String()
}
