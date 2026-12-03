package client_test

import (
	"bytes"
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
	"github.com/enher36/tickrelay/internal/exchange/binance"
	"github.com/enher36/tickrelay/internal/hub"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/proxy"
	"github.com/enher36/tickrelay/internal/pusher"
	"github.com/enher36/tickrelay/internal/security"
	"github.com/enher36/tickrelay/internal/server"
	"github.com/enher36/tickrelay/pkg/client"
	"github.com/gorilla/websocket"
)

func TestRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tick := make(chan struct{}, 1)
	var streamsStarted atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/ticker/24hr":
			if r.URL.Query().Get("symbol") != "BTCUSDT" {
				t.Errorf("unexpected symbol in %s", r.URL)
			}
			_, _ = io.WriteString(w, `{"symbol":"BTCUSDT","lastPrice":"110","bidPrice":"109","bidQty":"2","askPrice":"111","askQty":"3","openPrice":"100","highPrice":"120","lowPrice":"90","volume":"15","quoteVolume":"1550","priceChangePercent":"10","closeTime":1700000000000}`)
		case "/api/v3/klines":
			if r.URL.Query().Get("interval") != "1m" || r.URL.Query().Get("limit") != "2" {
				t.Errorf("unexpected kline query: %s", r.URL)
			}
			_, _ = io.WriteString(w, `[[1700000000000,"100","120","90","110","2",1700000059999,"214",12,"0.1","10","0"]]`)
		case "/api/v3/depth":
			_, _ = io.WriteString(w, `{"lastUpdateId":12,"bids":[["109","3"]],"asks":[["111","2"]]}`)
		case "/fapi/v1/premiumIndex":
			_, _ = io.WriteString(w, `{"symbol":"BTCUSDT","markPrice":"111","indexPrice":"110","lastFundingRate":"0.0002","nextFundingTime":1700028800000,"time":1700000000000}`)
		case "/api/v3/echo":
			body, _ := io.ReadAll(r.Body)
			if r.Method != "POST" || r.URL.RawQuery != "z=%2F&x=b%20c&z=a" || r.Header.Get("X-MBX-APIKEY") != "exchange-key" ||
				r.Header.Get("X-API-Key") != "" || r.Header.Get("X-Signature") != "" || string(body) != "payload" {
				t.Errorf("unexpected proxy request: %s %s %q", r.Method, r.URL, body)
			}
			w.Header().Set("X-Upstream", "exchange")
			w.WriteHeader(201)
			_, _ = io.WriteString(w, "relay")
		case "/ws":
			upgrader := websocket.Upgrader{}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			streamsStarted.Add(1)
			_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
			var sub struct{ Params []string }
			if err := conn.ReadJSON(&sub); err != nil || len(sub.Params) != 1 || sub.Params[0] != "btcusdt@ticker" {
				t.Errorf("Binance subscription = %+v, err = %v", sub, err)
				return
			}
			select {
			case <-tick:
			case <-ctx.Done():
				return
			}
			frame := `{"e":"24hrTicker","E":1700000000000,"s":"BTCUSDT","p":"10","P":"10","c":"110","Q":"0.4","b":"109","B":"2","a":"111","A":"3","o":"100","h":"120","l":"90","v":"20","q":"2200","O":1699913600000,"C":1700000000000}`
			if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
				t.Error(err)
				return
			}
			_, _, _ = conn.ReadMessage()
		default:
			http.NotFound(w, r)
		}
	}))
	defer up.Close()

	type wireRequest struct {
		body    []byte
		headers http.Header
	}
	const pushSecret = "shared-webhook-key"
	received := make(chan client.WebhookBatch, 1)
	raw := make(chan wireRequest, 1)
	verified := client.WebhookMiddleware(pushSecret, 30*time.Second, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") != "" || r.ContentLength < 1 || r.Header.Get("X-Job") != "integration" {
			t.Error("middleware body or headers not decoded")
		}
		var batch client.WebhookBatch
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		select {
		case received <- batch:
		default:
			t.Error("unexpected duplicate delivery")
		}
		w.WriteHeader(204)
	}))
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(body))
		select {
		case raw <- wireRequest{body, r.Header.Clone()}:
		default:
		}
		verified.ServeHTTP(w, r)
	}))
	defer b.Close()

	cfg := config.Default()
	cfg.Security.APIKeys = []string{"gateway-key"}
	cfg.Security.HMACSecret, cfg.Security.RequireHMAC = "gateway-secret", true
	cfg.Proxy.Enabled, cfg.Proxy.AllowPrivateHeaders = true, true
	cfg.Proxy.AllowedMethods = []string{"GET", "POST"}
	cfg.Outbound.MaxRetries = 0
	cfg.Exchanges.Binance.SpotBaseURL, cfg.Exchanges.Binance.FuturesBaseURL = up.URL, up.URL
	cfg.Exchanges.Binance.SpotWSURL = "ws" + strings.TrimPrefix(up.URL, "http") + "/ws"
	cfg.Push = config.PushConfig{Enabled: true, Jobs: []config.PushJobConfig{{
		Name: "push-test", Enabled: true, Mode: "ws", Exchange: model.ExchangeBinance, Market: model.MarketSpot,
		Channel: model.ChannelTicker, Symbol: "BTC-USDT", SinkType: "webhook", TargetURL: b.URL + "/hook?job=integration",
		HMACSecret: pushSecret, Headers: map[string]string{"X-Job": "integration"}, BatchSize: 1, FlushIntervalMs: 1000,
		Gzip: true, QueueSize: 16,
	}}}
	collector := metrics.New()
	outbound, err := exchange.NewHTTPClient(cfg.Outbound, nil, collector)
	if err != nil {
		t.Fatal(err)
	}
	defer outbound.CloseIdleConnections()
	adapters := exchange.NewRegistry(binance.New(cfg.Exchanges.Binance, outbound))
	streams := hub.New(adapters, collector)
	push := pusher.New(cfg.Push, adapters, streams, collector)
	auth, err := security.NewAuthenticator(cfg.Security, cfg.Proxy.MaxBodyBytes)
	if err != nil {
		t.Fatal(err)
	}
	gateway := server.New(cfg, adapters, cache.New[string, any](cfg.Cache.MaxEntries), collector, auth, streams,
		proxy.New(cfg.Proxy, adapters, outbound.Transport(), nil, collector), push, slog.New(slog.NewTextHandler(io.Discard, nil)))
	a := httptest.NewServer(gateway.Handler())
	defer a.Close()
	defer func() {
		limit, stop := context.WithTimeout(context.Background(), 4*time.Second)
		defer stop()
		if err := gateway.Shutdown(limit); err != nil {
			t.Error(err)
		}
	}()
	push.Start(ctx)

	c, err := client.New(client.Options{BaseURL: a.URL, APIKey: cfg.Security.APIKeys[0], HMACSecret: cfg.Security.HMACSecret, UseHMAC: true})
	if err != nil {
		t.Fatal(err)
	}
	q := client.MarketQuery{Exchange: "binance", Symbol: "BTC-USDT"}
	health, err := c.Health(ctx)
	if err != nil || health.Status != "ok" || health.Time <= 0 {
		t.Fatalf("health: %+v, %v", health, err)
	}
	ticker, err := c.GetTicker(ctx, q)
	if err != nil || ticker.Data.Last != 110 || ticker.Meta.RequestID == "" || ticker.Code != 0 {
		t.Fatalf("ticker: %+v, %v", ticker, err)
	}
	all, err := c.GetAllTickers(ctx, q)
	if err != nil || len(all.Data.Results) != 1 || all.Data.Results["binance"].Symbol != "BTC-USDT" || len(all.Data.Errors) != 0 {
		t.Fatalf("all: %+v, %v", all, err)
	}
	klines, err := c.GetKlines(ctx, q, client.KlineOptions{Interval: "1m", Limit: 2})
	if err != nil || len(klines.Data) != 1 || klines.Data[0].Close != 110 {
		t.Fatalf("klines: %+v, %v", klines, err)
	}
	_, err = c.GetKlines(ctx, q, client.KlineOptions{Interval: "1m", Limit: 1001})
	var queryErr *client.HTTPError
	if !errors.As(err, &queryErr) || queryErr.StatusCode != 400 {
		t.Fatalf("invalid kline limit: %v", err)
	}
	book, err := c.GetOrderBook(ctx, q, 2)
	if err != nil || book.Data.Sequence != 12 || len(book.Data.Bids) != 1 || book.Data.Bids[0].Price != 109 {
		t.Fatalf("book: %+v, %v", book, err)
	}
	funding, err := c.GetFundingRate(ctx, q, client.FundingRateOptions{})
	if err != nil || len(funding.Data) != 1 || funding.Data[0].Rate != .0002 {
		t.Fatalf("funding: %+v, %v", funding, err)
	}
	jobs, err := c.GetPushStatus(ctx)
	if err != nil || len(jobs.Data) != 1 || !jobs.Data[0].Running {
		t.Fatalf("jobs: %+v, %v", jobs, err)
	}
	response, err := c.ProxyRequest(ctx, "POST", "binance", "default", "/api/v3/echo", "z=%2F&x=b%20c&z=a",
		http.Header{"X-Mbx-Apikey": {"exchange-key"}}, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != 201 || response.Header.Get("X-Upstream") != "exchange" || string(body) != "relay" {
		t.Fatalf("proxy: %s %q %v", response.Status, body, response.Header)
	}
	stop := errors.New("stream sample received")
	err = c.Stream(ctx, []client.Subscription{{Exchange: "binance", Channel: "ticker", Symbol: "BTC-USDT"}}, func(msg *client.StreamMessage) error {
		switch msg.Type {
		case "ack":
			tick <- struct{}{}
		case "data":
			var value client.Ticker
			if err := json.Unmarshal(msg.Data, &value); err != nil || msg.Symbol != "BTC-USDT" || value.Last != 110 {
				return fmt.Errorf("unexpected data: %+v, %v", msg, err)
			}
			return stop
		case "error":
			return errors.New(msg.Error)
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("stream: %v", err)
	}
	select {
	case batch := <-received:
		if batch.Job != "push-test" || batch.Count != 1 || batch.SentAt <= 0 || len(batch.Items) != 1 || batch.Items[0].Symbol != "BTC-USDT" {
			t.Fatalf("webhook batch: %+v", batch)
		}
	case <-ctx.Done():
		t.Fatal("webhook delivery timed out")
	}
	if streamsStarted.Load() != 1 {
		t.Fatalf("push and SDK did not share the upstream: %d sessions", streamsStarted.Load())
	}
	wire := <-raw
	if wire.headers.Get("Content-Encoding") != "gzip" {
		t.Fatal("wire body was not gzip")
	}
	newRequest := func(body []byte) *http.Request {
		r := httptest.NewRequest("POST", b.URL+"/hook?job=integration", bytes.NewReader(body))
		r.Header = wire.headers.Clone()
		return r
	}
	if decoded, err := client.VerifyWebhookRequest(pushSecret, 30*time.Second, newRequest(wire.body)); err != nil || !json.Valid(decoded) {
		t.Fatalf("standalone verifier: %q, %v", decoded, err)
	}
	modified := bytes.Clone(wire.body)
	modified[len(modified)-1] ^= 1
	if _, err := client.VerifyWebhookRequest(pushSecret, 30*time.Second, newRequest(modified)); err == nil {
		t.Fatal("tampered payload was accepted")
	}
	rec := httptest.NewRecorder()
	verified.ServeHTTP(rec, newRequest(wire.body))
	if rec.Code != 401 {
		t.Fatalf("replayed nonce returned %d", rec.Code)
	}
}

func TestStreamReconnectsAndResubscribes(t *testing.T) {
	var connections atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var command struct {
			Op   string
			Args []client.Subscription
		}
		if err := conn.ReadJSON(&command); err != nil || command.Op != "subscribe" || len(command.Args) != 1 || command.Args[0].Symbol != "ETH-USDT" {
			t.Errorf("reconnect subscription = %+v, err = %v", command, err)
			return
		}
		if connections.Add(1) == 2 {
			_ = conn.WriteJSON(client.StreamMessage{Type: "data", Symbol: "ETH-USDT"})
		}
	}))
	defer a.Close()
	c, err := client.New(client.Options{BaseURL: a.URL, WSBaseURL: "ws" + strings.TrimPrefix(a.URL, "http")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	err = c.Stream(ctx, []client.Subscription{{Symbol: "ETH-USDT"}}, func(msg *client.StreamMessage) error {
		if msg.Symbol == "ETH-USDT" {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || connections.Load() != 2 {
		t.Fatalf("stream result = %v, connections = %d", err, connections.Load())
	}
}
