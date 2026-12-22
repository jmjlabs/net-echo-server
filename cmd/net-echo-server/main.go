package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jmjlabs/net-echo-server/internal/demo"
	"github.com/jmjlabs/net-echo-server/internal/server"
)

func main() {
	var cfg server.Config
	runDemo := flag.Bool("demo", false, "run self-contained RFC 862 protocol walkthrough and exit")
	flag.StringVar(&cfg.TCPAddr, "tcp-addr", ":7007", "TCP listen address (empty to disable)")
	flag.StringVar(&cfg.UDPAddr, "udp-addr", ":7007", "UDP listen address (empty to disable)")
	flag.IntVar(&cfg.MaxConns, "max-conns", 1024, "maximum concurrent TCP connections")
	flag.IntVar(&cfg.BufferSize, "buffer-size", 32768, "per-connection stream buffer size in bytes")
	flag.Int64Var(&cfg.MaxSessionBytes, "max-session-bytes", 0, "optional per-session byte cap (0 for unlimited)")
	flag.DurationVar(&cfg.ReadTimeout, "read-timeout", 60*time.Second, "idle read deadline per TCP session")
	flag.DurationVar(&cfg.WriteTimeout, "write-timeout", 15*time.Second, "write deadline per TCP chunk")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "graceful drain timeout")
	flag.Parse()

	if *runDemo {
		if err := demo.RunCLI(os.Stdout); err != nil {
			os.Exit(1)
		}
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg.Logger = logger

	srv, err := server.New(cfg)
	if err != nil {
		logger.Error("invalid server configuration", "error", err)
		os.Exit(1)
	}

	if err := srv.Start(); err != nil {
		logger.Error("failed to start listeners", "error", err)
		os.Exit(1)
	}

	logger.Info("echo server started",
		"tcp_addr", srv.TCPAddr(),
		"udp_addr", srv.UDPAddr(),
		"max_conns", cfg.MaxConns,
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	logger.Info("initiating graceful shutdown", "timeout", shutdownTimeout.String())
	ctx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		logger.Error("shutdown completed with error", "error", err)
		os.Exit(1)
	}
	logger.Info("shutdown complete", "metrics", srv.Metrics())
}
