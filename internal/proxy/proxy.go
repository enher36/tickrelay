// Package proxy relays exchange HTTP requests to configured upstreams.
package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/ratelimit"
)

const Prefix = "/api/v1/proxy/"

type Proxy struct {
	cfg       config.ProxyConfig
	adapters  *exchange.Registry
	transport http.RoundTripper
	limits    *ratelimit.Registry
	metrics   *metrics.Collector
}

// New uses the exchange transport, including its configured outbound proxy.
func New(cfg config.ProxyConfig, adapters *exchange.Registry, transport http.RoundTripper, limits *ratelimit.Registry, collector *metrics.Collector) *Proxy {
	return &Proxy{cfg: cfg, adapters: adapters, transport: transport, limits: limits, metrics: collector}
}

// ValidPath checks the escaped request path before ServeMux can redirect a
// dirty path. Only the path portion of the upstream URL comes from the caller.
func ValidPath(u *url.URL) bool {
	escaped, ok := strings.CutPrefix(u.EscapedPath(), Prefix)
	if !ok {
		return false
	}
	parts := strings.Split(escaped, "/")
	if len(parts) < 3 {
		return false
	}
	for i, part := range parts {
		if part == "" && (i != len(parts)-1 || i == 2) {
			return false
		}
		for {
			segment, _, _ := strings.Cut(part, ";")
			if segment == "." || segment == ".." || strings.ContainsAny(part, "/\\?#\x00\r\n") || (i == 2 && strings.Contains(part, ":")) {
				return false
			}
			decoded, err := url.PathUnescape(part)
			if err != nil || decoded == part {
				break
			}
			part = decoded
		}
	}
	return true
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !p.cfg.Enabled {
		http.NotFound(w, r)
		return
	}
	if p.metrics != nil {
		p.metrics.RecordProxy()
	}
	if !ValidPath(r.URL) {
		http.Error(w, "invalid proxy path", http.StatusBadRequest)
		return
	}
	// WebSocket query credentials are for the stream endpoint. This HTTP
	// relay cannot handle upgrades and must never forward those credentials.
	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		http.Error(w, "websocket upgrades are unavailable on the proxy route", http.StatusBadRequest)
		return
	}
	if !slices.Contains(p.cfg.AllowedMethods, r.Method) {
		w.Header().Set("Allow", strings.Join(p.cfg.AllowedMethods, ", "))
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	parts := strings.SplitN(strings.TrimPrefix(r.URL.EscapedPath(), Prefix), "/", 3)
	name := model.Exchange(parts[0])
	scope := parts[1]
	if scope != "spot" && scope != "futures" && scope != "default" {
		http.Error(w, "invalid proxy scope", http.StatusBadRequest)
		return
	}
	adapter, ok := p.adapters.Get(name)
	if !ok {
		http.Error(w, "exchange unavailable", http.StatusNotFound)
		return
	}
	base, err := adapter.ResolveProxyBaseURL(scope)
	if err != nil {
		http.Error(w, "proxy scope unavailable", http.StatusBadRequest)
		return
	}
	target, err := url.Parse(base)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") ||
		target.Hostname() == "" || target.User != nil || target.Opaque != "" || target.Fragment != "" {
		http.Error(w, "invalid upstream base URL", http.StatusBadGateway)
		return
	}
	target.RawPath = strings.TrimRight(target.EscapedPath(), "/") + "/" + parts[2]
	target.Path, _ = url.PathUnescape(target.RawPath)
	if target.RawQuery != "" && r.URL.RawQuery != "" {
		target.RawQuery += "&"
	}
	target.RawQuery += r.URL.RawQuery
	target.ForceQuery = target.ForceQuery || r.URL.ForceQuery

	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(p.cfg.TimeoutSec)*time.Second)
	defer cancel()
	if r.ContentLength > p.cfg.MaxBodyBytes {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	var body []byte
	if r.Body != nil && r.Body != http.NoBody {
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, p.cfg.MaxBodyBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "cannot read request body", http.StatusBadRequest)
			}
			return
		}
	}
	if err := p.limits.Wait(ctx, name); err != nil {
		http.Error(w, "exchange rate limit exceeded", http.StatusTooManyRequests)
		return
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, target.String(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, "invalid upstream request", http.StatusBadGateway)
		return
	}
	req.Header = r.Header.Clone()
	stripHopHeaders(req.Header)
	for header := range req.Header {
		key := strings.ToLower(header)
		switch {
		case key == "x-api-key", key == "x-timestamp", key == "x-nonce", key == "x-signature":
			delete(req.Header, header)
		case key == "authorization":
			if !p.cfg.AllowPrivateHeaders {
				delete(req.Header, header)
			}
		case key == "x-mbx-apikey":
			if !p.cfg.AllowPrivateHeaders || name != model.ExchangeBinance {
				delete(req.Header, header)
			}
		case strings.HasPrefix(key, "ok-access-"):
			if !p.cfg.AllowPrivateHeaders || name != model.ExchangeOKX {
				delete(req.Header, header)
			}
		case strings.HasPrefix(key, "access-"):
			if !p.cfg.AllowPrivateHeaders || name != model.ExchangeBitget {
				delete(req.Header, header)
			}
		}
	}
	// Prevent Transport from decompressing the response when the caller
	// did not ask for compression.
	if req.Header.Get("Accept-Encoding") == "" {
		req.Header.Set("Accept-Encoding", "identity")
	}
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			http.Error(w, "upstream timed out", http.StatusGatewayTimeout)
		} else {
			http.Error(w, "upstream request failed", http.StatusBadGateway)
		}
		return
	}
	defer resp.Body.Close()
	stripHopHeaders(resp.Header)
	for key, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func stripHopHeaders(header http.Header) {
	for _, connection := range header.Values("Connection") {
		for _, name := range strings.Split(connection, ",") {
			header.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Proxy-Connection", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		header.Del(name)
	}
}
