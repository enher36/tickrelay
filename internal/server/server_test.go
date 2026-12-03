package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/cache"
	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/hub"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/proxy"
	"github.com/enher36/tickrelay/internal/pusher"
	"github.com/enher36/tickrelay/internal/security"
	"github.com/gorilla/websocket"
)

type gatewayAdapter struct {
	name  model.Exchange
	base  string
	fail  bool
	calls atomic.Int32
}

func (a *gatewayAdapter) Name() model.Exchange { return a.name }
func (a *gatewayAdapter) GetTicker(_ context.Context, q exchange.TickerQuery) (*model.Ticker, error) {
	call := a.calls.Add(1)
	if a.fail {
		return nil, errors.New("upstream unavailable")
	}
	return &model.Ticker{Exchange: a.name, Market: q.Market, Symbol: q.Symbol, Last: float64(call)}, nil
}
func (a *gatewayAdapter) GetKlines(_ context.Context, q exchange.KlineQuery) ([]model.Kline, error) {
	return []model.Kline{{Exchange: a.name, Market: q.Market, Interval: q.Interval, Symbol: q.Symbol, OpenTime: q.StartTime, CloseTime: q.EndTime, Close: float64(q.Limit)}}, nil
}
func (a *gatewayAdapter) GetOrderBook(_ context.Context, q exchange.OrderBookQuery) (*model.OrderBook, error) {
	return &model.OrderBook{Exchange: a.name, Market: q.Market, Symbol: q.Symbol, Sequence: int64(q.Depth)}, nil
}
func (a *gatewayAdapter) GetFundingRate(_ context.Context, q exchange.FundingRateQuery) ([]model.FundingRate, error) {
	if q.Market != model.MarketPerp || !q.History || q.Limit != 2 {
		return nil, fmt.Errorf("unexpected funding query: %+v", q)
	}
	return []model.FundingRate{{Exchange: a.name, Market: q.Market, Symbol: q.Symbol, Rate: 0.01}}, nil
}
func (a *gatewayAdapter) ResolveProxyBaseURL(string) (string, error) { return a.base, nil }
func (a *gatewayAdapter) StreamWS(ctx context.Context, sub exchange.WSSubscription, emit func(*model.StreamMessage)) error {
	emit(&model.StreamMessage{Type: model.StreamTypeData, Exchange: a.name, Market: sub.Market, Channel: sub.Channel, Symbol: sub.Symbol, Timestamp: 123})
	<-ctx.Done()
	return ctx.Err()
}

func TestGatewayRoutes(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/time" || r.URL.RawQuery != "x=%2f" || r.Header.Get(security.HeaderAPIKey) != "" {
			t.Errorf("unexpected relay request: %s", r.URL)
		}
		w.Header().Set("X-Upstream", "mock")
		w.WriteHeader(201)
		_, _ = io.WriteString(w, "relayed")
	}))
	defer upstream.Close()
	good := &gatewayAdapter{name: model.ExchangeBinance, base: upstream.URL}
	bad := &gatewayAdapter{name: model.ExchangeOKX, fail: true}
	cfg := config.Default()
	cfg.Cache.TickerTTLMs = 60000
	cfg.Proxy.Enabled = true
	cfg.Security.APIKeys = []string{"gateway-key"}
	cfg.Security.HMACSecret = "gateway-secret"
	cfg.Security.RequireHMAC = true
	cfg.Push.Jobs = []config.PushJobConfig{{Name: "disabled", Mode: "poll", SinkType: "webhook"}}
	adapters := exchange.NewRegistry(good, bad)
	collector := metrics.New()
	auth, err := security.NewAuthenticator(cfg.Security, cfg.Proxy.MaxBodyBytes)
	if err != nil {
		t.Fatal(err)
	}
	streams := hub.New(adapters, collector)
	relay := proxy.New(cfg.Proxy, adapters, upstream.Client().Transport, nil, collector)
	push := pusher.New(cfg.Push, adapters, streams, collector)
	gateway := New(cfg, adapters, cache.New[string, any](cfg.Cache.MaxEntries), collector, auth, streams, relay, push, slog.New(slog.NewTextHandler(io.Discard, nil)))
	target := httptest.NewServer(gateway.Handler())
	defer target.Close()
	shutdown := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := gateway.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
	defer shutdown()
	httpClient := target.Client()
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var nonce int
	sign := func(r *http.Request) {
		nonce++
		ts := fmt.Sprint(time.Now().Unix())
		n := fmt.Sprint(nonce)
		r.Header.Set(security.HeaderTimestamp, ts)
		r.Header.Set(security.HeaderNonce, n)
		r.Header.Set(security.HeaderSignature, security.ComputeSignature(cfg.Security.HMACSecret, r.Method, r.URL.EscapedPath(), r.URL.RawQuery, ts, n, nil))
	}
	get := func(path string, authenticated bool, want int) ([]byte, http.Header) {
		t.Helper()
		req, err := http.NewRequest("GET", target.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Request-ID", "test-request")
		if authenticated {
			req.Header.Set(security.HeaderAPIKey, "gateway-key")
			sign(req)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != want || resp.Header.Get("X-Request-ID") != "test-request" {
			t.Fatalf("GET %s: HTTP %d %q, want %d", path, resp.StatusCode, body, want)
		}
		return body, resp.Header
	}

	health, _ := get("/healthz", false, 200)
	if !strings.Contains(string(health), `"status":"ok"`) || !strings.Contains(string(health), `"time":`) {
		t.Fatalf("health: %s", health)
	}
	get("/readyz", false, 200)
	const market = "/api/v1/market/"
	const ticker = market + "ticker?exchange=binance&symbol=BTC-USDT"
	get(ticker, false, 401)
	get("/metrics?format=json", false, 401)
	for i, path := range []string{ticker, ticker, ticker + "&nocache=true", ticker} {
		data, _ := get(path, true, 200)
		var result model.APIResponse[model.Ticker]
		err := json.Unmarshal(data, &result)
		if err != nil || result.Code != 0 || result.Meta.Cached != (i == 1 || i == 3) ||
			result.Meta.RequestID != "test-request" || result.Meta.ServerTime == 0 || result.Meta.LatencyMs < 0 ||
			result.Data.Last != []float64{1, 1, 2, 1}[i] || result.Data.Market != model.MarketSpot {
			t.Fatalf("ticker response %d: %s, err %v", i, data, err)
		}
	}
	data, _ := get(market+"ticker?exchange=all&symbol=BTCUSDT", true, 200)
	var all model.APIResponse[aggregatedTickers]
	if err := json.Unmarshal(data, &all); err != nil || all.Data.Results["binance"].Last != 1 || all.Data.Errors["okx"] == "" || all.Meta.Cached {
		t.Fatalf("aggregate: %s, %v", data, err)
	}
	for _, tc := range []struct{ path, field string }{
		{market + "klines?exchange=binance&symbol=BTCUSDT&interval=1m&limit=2&start_time=100&end_time=200", `"close_time":200`},
		{market + "orderbook?exchange=binance&symbol=BTCUSDT&depth=5", `"sequence":5`},
		{market + "funding-rate?exchange=binance&symbol=BTCUSDT&history=true&limit=2", `"rate":0.01`},
		{"/api/v1/push/status", `"name":"disabled"`},
	} {
		data, _ := get(tc.path, true, 200)
		if !strings.Contains(string(data), tc.field) {
			t.Errorf("%s: %s", tc.path, data)
		}
	}
	get(market+"klines?exchange=binance&symbol=BTCUSDT&interval=1m&start_time=200&end_time=100", true, 400)
	get(market+"ticker?exchange=unknown&symbol=BTCUSDT", true, 404)
	data, header := get(proxy.Prefix+"binance/default/api/v3/time?x=%2f", true, 201)
	if string(data) != "relayed" || header.Get("X-Upstream") != "mock" {
		t.Fatalf("relay: %q %v", data, header)
	}
	get(proxy.Prefix+"binance/spot/a/../api", true, 400)
	get(proxy.Prefix+"binance/spot/a/%2e%2e/api", true, 400)

	wsURL := "ws" + strings.TrimPrefix(target.URL, "http") + "/ws/v1/stream"
	handshake, _ := http.NewRequest("GET", wsURL, nil)
	handshake.Header.Set("X-Request-ID", "ws-request")
	handshake.Header.Set(security.HeaderAPIKey, "gateway-key")
	sign(handshake)
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, handshake.Header)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if resp.Header.Get("X-Request-ID") != "ws-request" {
		t.Fatal("missing websocket request ID")
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if err := conn.WriteJSON(map[string]any{"op": "subscribe", "args": []map[string]string{{"exchange": "binance", "channel": "ticker", "symbol": "BTC-USDT"}}}); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"ack", "data"} {
		var message model.StreamMessage
		if err := conn.ReadJSON(&message); err != nil || message.Type != kind || message.Symbol != "BTC-USDT" {
			t.Fatalf("stream: %+v, %v, want %s", message, err, kind)
		}
	}
	data, _ = get("/metrics?format=json", true, 200)
	var snapshot metrics.MetricsSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil || snapshot.CacheHits < 3 || snapshot.CacheMisses < 5 ||
		snapshot.ProxyRequests != 3 || snapshot.WSDownstreamClients != 1 || snapshot.WSUpstreamSubscriptions != 1 {
		t.Fatalf("metrics: %s, %v", data, err)
	}
	data, header = get("/metrics", true, 200)
	if !strings.Contains(string(data), "tickrelay_proxy_requests_total 3") || !strings.Contains(header.Get("Content-Type"), "text/plain") {
		t.Fatalf("Prometheus metrics: %s", data)
	}
	shutdown()
	get("/readyz", false, 503)
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("websocket shutdown: %v", err)
	}
}
