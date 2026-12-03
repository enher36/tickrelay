package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/exchange/binance"
	"github.com/enher36/tickrelay/internal/exchange/bitget"
	"github.com/enher36/tickrelay/internal/exchange/okx"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/ratelimit"
)

func TestProxyRelay(t *testing.T) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	for _, name := range []string{"binance", "okx", "bitget"} {
		for _, private := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/private=%t", name, private), func(t *testing.T) {
				up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					payload, _ := io.ReadAll(r.Body)
					if r.Method != "POST" || r.URL.EscapedPath() != "/prefix/public/%41/" || r.URL.RawQuery != "x=a%20b&x=c&z=%2f" || string(payload) != "body" {
						t.Errorf("upstream request: %s %s %q", r.Method, r.URL, payload)
					}
					for _, key := range []string{"X-API-Key", "X-Timestamp", "X-Nonce", "X-Signature", "Connection", "X-Hop", "Proxy-Authorization"} {
						if r.Header.Get(key) != "" {
							t.Errorf("leaked %s", key)
						}
					}
					for key, exchangeName := range map[string]string{
						"Authorization": name, "X-MBX-APIKEY": "binance", "OK-ACCESS-PASSPHRASE": "okx", "ACCESS-KEY": "bitget",
					} {
						if got := r.Header.Get(key) != ""; got != (private && exchangeName == name) {
							t.Errorf("unexpected forwarding of %s: %v", key, got)
						}
					}
					if r.Header.Get("X-Public") != "yes" {
						t.Error("missing public header")
					}
					w.Header().Add("Set-Cookie", "a=1")
					w.Header().Add("Set-Cookie", "b=2")
					w.Header().Set("Location", "http://example.invalid/somewhere")
					w.Header().Set("Connection", "X-Upstream-Hop")
					w.Header().Set("X-Upstream-Hop", "secret")
					w.WriteHeader(http.StatusTemporaryRedirect)
					_, _ = io.WriteString(w, "redirect")
				}))
				defer up.Close()
				cfg := config.ExchangeConfig{SpotBaseURL: up.URL + "/prefix"}
				reg := exchange.NewRegistry(binance.New(cfg, nil), okx.New(cfg, nil), bitget.New(cfg, nil))
				collector := metrics.New()
				p := New(config.ProxyConfig{Enabled: true, AllowedMethods: []string{"GET", "POST"}, AllowPrivateHeaders: private, MaxBodyBytes: 8, TimeoutSec: 2},
					reg, transport, ratelimit.NewRegistry(nil), collector)
				req := httptest.NewRequest("POST", Prefix+name+"/default/public/%41/?x=a%20b&x=c&z=%2f", strings.NewReader("body"))
				req.Header.Set("Connection", "keep-alive, X-Hop")
				req.Header.Set("X-Public", "yes")
				for _, key := range []string{"X-API-Key", "X-Timestamp", "X-Nonce", "X-Signature", "X-Hop", "Proxy-Authorization", "Authorization",
					"X-MBX-APIKEY", "OK-ACCESS-PASSPHRASE", "ACCESS-KEY"} {
					req.Header.Set(key, "value")
				}
				rec := httptest.NewRecorder()
				p.ServeHTTP(rec, req)
				if rec.Code != 307 || rec.Body.String() != "redirect" || len(rec.Header().Values("Set-Cookie")) != 2 ||
					rec.Header().Get("Location") != "http://example.invalid/somewhere" || rec.Header().Get("X-Upstream-Hop") != "" ||
					collector.Snapshot().ProxyRequests != 1 {
					t.Fatalf("relay result: %d %q %v", rec.Code, rec.Body.String(), rec.Header())
				}
			})
		}
	}
}

func TestProxyRejectsBeforeUpstream(t *testing.T) {
	var called atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer up.Close()
	reg := exchange.NewRegistry(binance.New(config.ExchangeConfig{SpotBaseURL: up.URL, FuturesBaseURL: up.URL}, nil))
	p := New(config.ProxyConfig{Enabled: true, AllowedMethods: []string{"GET", "POST"}, MaxBodyBytes: 4, TimeoutSec: 1}, reg, up.Client().Transport, nil, nil)
	for _, tc := range []struct {
		method, path, body string
		unknownLength      bool
		want               int
	}{
		{"DELETE", "binance/spot/api", "", false, 405},
		{"GET", "invalid/spot/api", "", false, 404},
		{"GET", "binance/perp/api", "", false, 400},
		{"GET", "binance/spot/../api", "", false, 400},
		{"GET", "binance/spot/%2e%2e/api", "", false, 400},
		{"GET", "binance/spot/%252e%252e/api", "", false, 400},
		{"GET", "binance/spot/..;param/api", "", false, 400},
		{"GET", "binance/spot/%2e%2e%5capi", "", false, 400},
		{"GET", "binance/spot//127.0.0.1", "", false, 400},
		{"GET", "binance/spot/http:%2f%2f127.0.0.1", "", false, 400},
		{"POST", "binance/spot/api", "12345", false, 413},
		{"POST", "binance/spot/api", "12345", true, 413},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, Prefix+tc.path, strings.NewReader(tc.body))
		if tc.unknownLength {
			req.ContentLength = -1
		}
		p.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
	rec := httptest.NewRecorder()
	upgrade := httptest.NewRequest("GET", Prefix+"binance/spot/api?api_key=gateway-key", nil)
	upgrade.Header.Set("Connection", "Upgrade")
	upgrade.Header.Set("Upgrade", "websocket")
	p.ServeHTTP(rec, upgrade)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("websocket upgrade returned %d", rec.Code)
	}
	if called.Load() != 0 {
		t.Fatal("invalid requests reached upstream")
	}
	rec = httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("GET", Prefix+"binance/futures/api", nil))
	if rec.Code != 204 || called.Load() != 1 {
		t.Fatalf("valid request: status %d, calls %d", rec.Code, called.Load())
	}
}
