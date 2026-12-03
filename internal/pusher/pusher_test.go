package pusher

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/hub"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/security"
	"github.com/gorilla/websocket"
)

type testAdapter struct {
	exchange.Adapter
	run func(context.Context, exchange.WSSubscription, func(*model.StreamMessage)) error
}

func (testAdapter) Name() model.Exchange { return model.ExchangeBinance }
func (a testAdapter) StreamWS(ctx context.Context, sub exchange.WSSubscription, emit func(*model.StreamMessage)) error {
	return a.run(ctx, sub, emit)
}
func (testAdapter) GetTicker(_ context.Context, q exchange.TickerQuery) (*model.Ticker, error) {
	return &model.Ticker{Exchange: model.ExchangeBinance, Market: q.Market, Symbol: q.Symbol, Last: 42}, nil
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for delivery")
		var zero T
		return zero
	}
}

func shutdown(t *testing.T, e *Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := e.Stop(ctx); err != nil {
		t.Error(err)
	}
}

func TestSignedGzipWebhookBatchAndRetry(t *testing.T) {
	const secret = "webhook-secret"
	type request struct {
		nonce string
		batch struct {
			Job    string
			SentAt int64 `json:"sent_at"`
			Count  int
			Items  []model.StreamMessage
		}
	}
	seen := make(chan request, 3)
	var attempts atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, err := io.ReadAll(r.Body)
		nonce := r.Header.Get(security.HeaderNonce)
		if err != nil || nonce == "" || r.Header.Get("Content-Encoding") != "gzip" || r.Header.Get("X-Custom") != "test" ||
			!security.VerifySignature(secret, r.Method, r.URL.EscapedPath(), r.URL.RawQuery,
				r.Header.Get(security.HeaderTimestamp), nonce, wire, r.Header.Get(security.HeaderSignature)) {
			t.Errorf("invalid signed request: path %s, read error %v", r.URL, err)
		}
		reader, err := gzip.NewReader(strings.NewReader(string(wire)))
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		defer reader.Close()
		result := request{nonce: nonce}
		if err := json.NewDecoder(reader).Decode(&result.batch); err != nil {
			t.Error(err)
		}
		seen <- result
		if attempts.Add(1) == 1 {
			w.WriteHeader(500)
		} else {
			w.WriteHeader(204)
		}
	}))
	defer target.Close()
	reg := exchange.NewRegistry(testAdapter{run: func(ctx context.Context, sub exchange.WSSubscription, emit func(*model.StreamMessage)) error {
		for i := range 3 {
			emit(&model.StreamMessage{Type: model.StreamTypeData, Symbol: sub.Symbol, Timestamp: int64(i + 1)})
		}
		<-ctx.Done()
		return ctx.Err()
	}})
	collector := metrics.New()
	streams := hub.New(reg, collector)
	defer streams.Close(context.Background())
	e := New(config.PushConfig{Enabled: true, Jobs: []config.PushJobConfig{{
		Name: "batch", Enabled: true, Mode: "ws", Exchange: model.ExchangeBinance, Market: model.MarketSpot,
		Channel: model.ChannelTicker, Symbol: "BTC-USDT", SinkType: "webhook", TargetURL: target.URL + "/push?format=raw",
		HMACSecret: secret, Headers: map[string]string{"X-Custom": "test"}, BatchSize: 2, FlushIntervalMs: 500,
		Gzip: true, MaxRetries: 1, QueueSize: 8,
	}}}, reg, streams, collector)
	e.Start(context.Background())
	defer shutdown(t, e)
	first, retry, flushed := wait(t, seen), wait(t, seen), wait(t, seen)
	if first.nonce == retry.nonce || first.batch.Count != 2 || retry.batch.Count != 2 || flushed.batch.Count != 1 ||
		retry.batch.Job != "batch" || retry.batch.SentAt <= 0 || retry.batch.Items[1].Timestamp != 2 || flushed.batch.Items[0].Timestamp != 3 {
		t.Fatalf("first=%+v retry=%+v flushed=%+v", first, retry, flushed)
	}
	if status := e.Status()[0]; !status.Running || !status.Enabled || status.Mode != "ws" || status.SinkType != "webhook" {
		t.Fatalf("running status: %+v", status)
	}
	shutdown(t, e)
	if status := e.Status()[0]; status.Running || status.Sent != 3 || status.Retried != 1 || status.QueueDepth != 0 ||
		status.Failed != 0 || status.LastSentAt == 0 || status.LastError != "webhook HTTP 500" {
		t.Fatalf("stopped status: %+v", status)
	}
	if stats := collector.Snapshot().Push; stats.Sent != 3 || stats.Retried != 1 {
		t.Fatalf("push metrics: %+v", stats)
	}
}

func TestReverseWSReconnectAndPoll(t *testing.T) {
	var connections atomic.Int32
	deliveries := make(chan int32, 2)
	upgrader := websocket.Upgrader{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Custom") != "test" || !security.VerifySignature("reverse-secret", r.Method, r.URL.EscapedPath(), r.URL.RawQuery,
			r.Header.Get(security.HeaderTimestamp), r.Header.Get(security.HeaderNonce), nil, r.Header.Get(security.HeaderSignature)) {
			t.Error("handshake authentication missing")
			w.WriteHeader(401)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		number := connections.Add(1)
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var msg struct {
			Type string
			Data model.Ticker
		}
		if err := conn.ReadJSON(&msg); err != nil || msg.Type != "data" || msg.Data.Last != 42 {
			t.Errorf("message = %+v, err = %v", msg, err)
			return
		}
		if number <= 2 {
			deliveries <- number
		}
		if number > 1 {
			for {
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer target.Close()
	reg := exchange.NewRegistry(testAdapter{})
	collector := metrics.New()
	e := New(config.PushConfig{Enabled: true, Jobs: []config.PushJobConfig{{
		Name: "reverse", Enabled: true, Mode: "poll", PollIntervalMs: 20, Exchange: model.ExchangeBinance, Market: model.MarketSpot,
		Channel: model.ChannelTicker, Symbol: "BTC-USDT", SinkType: "reverse_ws", TargetURL: "ws" + strings.TrimPrefix(target.URL, "http") + "/stream",
		HMACSecret: "reverse-secret", Headers: map[string]string{"X-Custom": "test"}, QueueSize: 2,
	}}}, reg, nil, collector)
	e.Start(context.Background())
	defer shutdown(t, e)
	if first, second := wait(t, deliveries), wait(t, deliveries); first != 1 || second != 2 {
		t.Fatalf("connection order: %d %d", first, second)
	}
	shutdown(t, e)
	if st := e.Status()[0]; st.Running || st.Sent < 2 || st.Retried < 1 || st.Failed < 1 || st.LastSentAt == 0 {
		t.Fatalf("reverse status: %+v", st)
	}
}

func TestFullQueueCountsDrops(t *testing.T) {
	release := make(chan struct{})
	arrived := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(204)
	}))
	defer target.Close()
	reg := exchange.NewRegistry(testAdapter{})
	collector := metrics.New()
	e := New(config.PushConfig{Enabled: true, Jobs: []config.PushJobConfig{{
		Name: "queue", Enabled: true, Mode: "poll", PollIntervalMs: 5, Exchange: model.ExchangeBinance, Market: model.MarketSpot,
		Channel: model.ChannelTicker, Symbol: "BTC-USDT", SinkType: "webhook", TargetURL: target.URL,
		BatchSize: 1, FlushIntervalMs: 10, QueueSize: 1,
	}}}, reg, nil, collector)
	defer shutdown(t, e)
	defer close(release)
	e.Start(context.Background())
	wait(t, arrived)
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		st := e.Status()[0]
		if st.QueueDepth == 1 && st.Dropped > 0 && collector.Snapshot().Push.Dropped > 0 {
			return
		}
	}
	t.Fatalf("full queue status: %+v", e.Status()[0])
}
