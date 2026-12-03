package hub

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/gorilla/websocket"
)

type streamAdapter struct {
	exchange.Adapter
	run func(context.Context, exchange.WSSubscription, func(*model.StreamMessage)) error
}

func (streamAdapter) Name() model.Exchange { return model.ExchangeBinance }
func (a streamAdapter) StreamWS(ctx context.Context, sub exchange.WSSubscription, emit func(*model.StreamMessage)) error {
	return a.run(ctx, sub, emit)
}

func waitValue[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value, ok := <-ch:
		if !ok {
			t.Fatal("channel closed")
		}
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for value")
		var zero T
		return zero
	}
}

func closeHub(t *testing.T, h *Hub) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := h.Close(ctx); err != nil {
		t.Error(err)
	}
}

func TestWebSocketFanOutAndTeardown(t *testing.T) {
	var runs atomic.Int32
	started := make(chan struct{}, 2)
	updates := make(chan *model.StreamMessage)
	exited := make(chan struct{}, 2)
	adapter := streamAdapter{run: func(ctx context.Context, _ exchange.WSSubscription, emit func(*model.StreamMessage)) error {
		runs.Add(1)
		started <- struct{}{}
		for {
			select {
			case msg := <-updates:
				emit(msg)
			case <-ctx.Done():
				exited <- struct{}{}
				return ctx.Err()
			}
		}
	}}
	collector := metrics.New()
	h := New(exchange.NewRegistry(adapter), collector)
	defer closeHub(t, h)
	server := httptest.NewServer(http.HandlerFunc(h.ServeWS))
	defer server.Close()
	dial := func() *websocket.Conn {
		conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	command := func(conn *websocket.Conn, op, symbol string) {
		t.Helper()
		err := conn.WriteJSON(map[string]any{"op": op, "args": []map[string]string{{
			"exchange": "binance", "market": "spot", "channel": "ticker", "symbol": symbol, "interval": "1m",
		}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(conn *websocket.Conn, kind string) model.StreamMessage {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var msg model.StreamMessage
		if err := conn.ReadJSON(&msg); err != nil || msg.Type != kind {
			t.Fatalf("message = %+v, error = %v, want %s", msg, err, kind)
		}
		return msg
	}
	first, second := dial(), dial()
	command(first, "subscribe", "BTC-USDT")
	read(first, model.StreamTypeAck)
	waitValue(t, started)
	command(second, "subscribe", "btcusdt")
	read(second, model.StreamTypeAck)
	local, unsubscribe, err := h.Subscribe(exchange.WSSubscription{Exchange: model.ExchangeBinance, Market: model.MarketSpot,
		Channel: model.ChannelTicker, Symbol: "BTC_USDT"})
	if err != nil {
		t.Fatal(err)
	}
	defer unsubscribe()
	select {
	case updates <- &model.StreamMessage{Type: model.StreamTypeData, Symbol: "BTC-USDT", Timestamp: 22}:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not accept an update")
	}
	for _, client := range []*websocket.Conn{first, second} {
		if msg := read(client, model.StreamTypeData); msg.Timestamp != 22 {
			t.Fatalf("data = %+v", msg)
		}
	}
	if msg := waitValue(t, local); msg.Timestamp != 22 {
		t.Fatalf("internal data = %+v", msg)
	}
	snapshot := collector.Snapshot()
	if runs.Load() != 1 || snapshot.WSUpstreamSubscriptions != 1 || snapshot.WSDownstreamClients != 2 {
		t.Fatalf("runs = %d, metrics = %+v", runs.Load(), snapshot)
	}
	if err := second.WriteJSON(map[string]string{"op": "ping"}); err != nil {
		t.Fatal(err)
	}
	read(second, model.StreamTypePong)
	command(first, "unsubscribe", "BTC-USDT")
	read(first, model.StreamTypeAck)
	unsubscribe()
	command(second, "unsubscribe", "BTC-USDT")
	read(second, model.StreamTypeAck)
	waitValue(t, exited)
	if collector.Snapshot().WSUpstreamSubscriptions != 0 {
		t.Fatal("topic remains active")
	}
	closeHub(t, h)
	if collector.Snapshot().WSDownstreamClients != 0 {
		t.Fatal("downstream clients remain active")
	}
}

func TestReconnectAndSlowSubscriber(t *testing.T) {
	var runs atomic.Int32
	flooded := make(chan struct{}, 1)
	exited := make(chan struct{}, 1)
	adapter := streamAdapter{run: func(ctx context.Context, _ exchange.WSSubscription, emit func(*model.StreamMessage)) error {
		if runs.Add(1) == 1 {
			return errors.New("temporary disconnect")
		}
		for i := range bufferSize * 4 {
			emit(&model.StreamMessage{Type: model.StreamTypeData, Timestamp: int64(i)})
		}
		flooded <- struct{}{}
		<-ctx.Done()
		exited <- struct{}{}
		return ctx.Err()
	}}
	h := New(exchange.NewRegistry(adapter), metrics.New())
	defer closeHub(t, h)
	ch, stop, err := h.Subscribe(exchange.WSSubscription{Exchange: model.ExchangeBinance, Channel: model.ChannelTicker, Symbol: "BTC-USDT"})
	if err != nil {
		t.Fatal(err)
	}
	if msg := waitValue(t, ch); msg.Type != model.StreamTypeError {
		t.Fatalf("disconnect event = %+v", msg)
	}
	waitValue(t, flooded)
	if runs.Load() != 2 || len(ch) != bufferSize {
		t.Fatalf("runs = %d, buffer = %d", runs.Load(), len(ch))
	}
	for i := range bufferSize {
		if got := waitValue(t, ch).Timestamp; got != int64(3*bufferSize+i) {
			t.Fatalf("message = %d, want %d", got, 3*bufferSize+i)
		}
	}
	stop()
	stop()
	waitValue(t, exited)
	if _, ok := <-ch; ok {
		t.Fatal("subscriber channel remains open")
	}
}
