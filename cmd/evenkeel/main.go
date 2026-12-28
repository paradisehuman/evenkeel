// Command evenkeel is an HTTP load balancer with health checks.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/paradisehuman/evenkeel/internal/app"
	"github.com/paradisehuman/evenkeel/internal/config"
)

// version is set by the release build.
var version = "dev"

func main() {
	path := flag.String("config", "evenkeel.json", "path to the configuration file")
	check := flag.Bool("check", false, "validate the configuration and exit")
	debug := flag.Bool("debug", false, "log failed attempts and health checks")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("evenkeel", version)
		return
	}
	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "evenkeel:", err)
		os.Exit(2)
	}
	if *check {
		fmt.Println("configuration is valid")
		return
	}

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, stop catching them: a second one kills.
	context.AfterFunc(ctx, stop)

	if err := app.Run(ctx, cfg, log, nil); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}
