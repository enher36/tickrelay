// Package server exposes the HTTP and WebSocket gateway.
package server

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/enher36/tickrelay/internal/cache"
	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/hub"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/proxy"
	"github.com/enher36/tickrelay/internal/pusher"
	"github.com/enher36/tickrelay/internal/security"
)

const proxyRoute = proxy.Prefix + "{exchange}/{scope}/{path...}"

type Server struct {
	cfg      config.Config
	adapters *exchange.Registry
	cache    *cache.TTLCache[string, any]
	metrics  *metrics.Collector
	hub      *hub.Hub
	push     *pusher.Engine
	logger   *slog.Logger
	http     *http.Server
	ready    atomic.Bool
}

func New(cfg config.Config, adapters *exchange.Registry, marketCache *cache.TTLCache[string, any], collector *metrics.Collector,
	auth *security.Authenticator, streams *hub.Hub, relay *proxy.Proxy, push *pusher.Engine, logger *slog.Logger) *Server {
	s := &Server{cfg: cfg, adapters: adapters, cache: marketCache, metrics: collector, hub: streams, push: push, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.readiness)
	mux.HandleFunc("GET /metrics", s.serveMetrics)
	mux.HandleFunc("GET /api/v1/market/ticker", s.ticker)
	mux.HandleFunc("GET /api/v1/market/klines", s.klines)
	mux.HandleFunc("GET /api/v1/market/orderbook", s.orderBook)
	mux.HandleFunc("GET /api/v1/market/funding-rate", s.fundingRate)
	mux.HandleFunc("GET /api/v1/push/status", s.pushStatus)
	mux.Handle(proxyRoute, relay)
	mux.HandleFunc("GET /ws/v1/stream", streams.ServeWS)

	routes := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, proxy.Prefix) && !proxy.ValidPath(r.URL) {
			relay.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
	s.http = &http.Server{Addr: cfg.Server.ListenAddr, Handler: s.middleware(mux, auth.Middleware(routes)),
		ReadTimeout: cfg.Server.ReadTimeout, WriteTimeout: cfg.Server.WriteTimeout, IdleTimeout: cfg.Server.IdleTimeout}
	s.ready.Store(len(adapters.EnabledExchanges()) > 0)
	return s
}

func (s *Server) Handler() http.Handler { return s.http.Handler }

func (s *Server) ListenAndServe() error {
	if tls := s.cfg.Server.TLS; tls.Enabled {
		return s.http.ListenAndServeTLS(tls.CertFile, tls.KeyFile)
	}
	return s.http.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.ready.Store(false)
	results := make(chan error, 3)
	go func() {
		err := s.http.Shutdown(ctx)
		if err != nil {
			_ = s.http.Close()
		}
		results <- err
	}()
	go func() { results <- s.hub.Close(ctx) }()
	go func() { results <- s.push.Stop(ctx) }()
	return errors.Join(<-results, <-results, <-results)
}

type requestInfo struct {
	id    string
	start time.Time
}

type requestKey struct{}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *responseWriter) WriteHeader(status int) {
	if status >= 200 || status == http.StatusSwitchingProtocols {
		if w.status != 0 {
			return
		}
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.status = http.StatusSwitchingProtocols
	}
	return conn, rw, err
}

func (s *Server) middleware(mux *http.ServeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := &responseWriter{ResponseWriter: w}
		info := requestInfo{id: requestID(r.Header.Get("X-Request-ID")), start: time.Now()}
		r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
		rw.Header().Set("X-Request-ID", info.id)
		route := "unmatched"
		defer func() {
			if rw.status == 0 {
				rw.status = http.StatusOK
			}
			method := r.Method
			switch method {
			case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
			default:
				method = "OTHER"
			}
			s.metrics.RecordHTTP(method, route, rw.status)
			s.logger.InfoContext(r.Context(), "http request", "method", r.Method, "route", route,
				"status", rw.status, "request_id", info.id, "latency_ms", time.Since(info.start).Milliseconds())
		}()
		defer func() {
			if reason := recover(); reason != nil {
				if reason == http.ErrAbortHandler {
					panic(reason)
				}
				s.logger.ErrorContext(r.Context(), "request panic", "request_id", info.id, "panic", reason, "stack", string(debug.Stack()))
				if rw.status != 0 {
					panic(http.ErrAbortHandler)
				}
				s.respond(rw, r, http.StatusInternalServerError, "internal server error", nil, "", "", false)
			}
		}()
		if strings.HasPrefix(r.URL.Path, proxy.Prefix) {
			route = proxyRoute
		} else if _, pattern := mux.Handler(r); pattern != "" {
			_, route, _ = strings.Cut(pattern, " ")
		}
		next.ServeHTTP(rw, r)
	})
}

func requestID(id string) string {
	if id != "" && len(id) <= 128 && strings.IndexFunc(id, func(r rune) bool { return r <= ' ' || r > '~' }) == -1 {
		return id
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(nonce[:])
}
