package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/enher36/tickrelay/internal/cache"
	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/exchange/binance"
	"github.com/enher36/tickrelay/internal/exchange/bitget"
	"github.com/enher36/tickrelay/internal/exchange/okx"
	"github.com/enher36/tickrelay/internal/hub"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/proxy"
	"github.com/enher36/tickrelay/internal/pusher"
	"github.com/enher36/tickrelay/internal/ratelimit"
	"github.com/enher36/tickrelay/internal/security"
	"github.com/enher36/tickrelay/internal/server"
)

func main() {
	path := flag.String("config", os.Getenv("TICKRELAY_CONFIG"), "path to the gateway YAML config")
	flag.Parse()
	if err := run(*path); err != nil {
		slog.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}

func run(path string) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.Logging.Level)); err != nil {
		return err
	}
	logOptions := &slog.HandlerOptions{Level: level}
	var handler slog.Handler = slog.NewJSONHandler(os.Stderr, logOptions)
	if cfg.Logging.Format == "text" {
		handler = slog.NewTextHandler(os.Stderr, logOptions)
	}
	logger := slog.New(handler)
	slog.SetDefault(logger)

	collector := metrics.New()
	exchangeLimits := make(map[model.Exchange]ratelimit.LimitConfig)
	for _, name := range []model.Exchange{model.ExchangeOKX, model.ExchangeBinance, model.ExchangeBitget} {
		if ex, _ := cfg.Exchanges.Get(name); ex.Enabled {
			exchangeLimits[name] = ratelimit.LimitConfig{RPS: ex.RateLimitRPS, Burst: ex.RateLimitBurst}
		}
	}
	limits := ratelimit.NewRegistry(exchangeLimits)
	outbound, err := exchange.NewHTTPClient(cfg.Outbound, limits, collector)
	if err != nil {
		return err
	}
	defer outbound.CloseIdleConnections()
	var enabled []exchange.Adapter
	if cfg.Exchanges.OKX.Enabled {
		enabled = append(enabled, okx.New(cfg.Exchanges.OKX, outbound))
	}
	if cfg.Exchanges.Binance.Enabled {
		enabled = append(enabled, binance.New(cfg.Exchanges.Binance, outbound))
	}
	if cfg.Exchanges.Bitget.Enabled {
		enabled = append(enabled, bitget.New(cfg.Exchanges.Bitget, outbound))
	}
	adapters := exchange.NewRegistry(enabled...)
	auth, err := security.NewAuthenticator(cfg.Security, cfg.Proxy.MaxBodyBytes)
	if err != nil {
		return err
	}
	streams := hub.New(adapters, collector)
	relay := proxy.New(cfg.Proxy, adapters, outbound.Transport(), limits, collector)
	push := pusher.New(cfg.Push, adapters, streams, collector)
	gateway := server.New(*cfg, adapters, cache.New[string, any](cfg.Cache.MaxEntries), collector, auth, streams, relay, push, logger)

	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	push.Start(context.Background())
	served := make(chan error, 1)
	go func() {
		logger.Info("gateway listening", "address", cfg.Server.ListenAddr, "tls", cfg.Server.TLS.Enabled, "exchanges", adapters.EnabledExchanges())
		served <- gateway.ListenAndServe()
	}()
	select {
	case <-signals.Done():
	case err = <-served:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		} else if err != nil {
			err = fmt.Errorf("serve gateway: %w", err)
		}
	}
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()
	return errors.Join(err, gateway.Shutdown(shutdown))
}
