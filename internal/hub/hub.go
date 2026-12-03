// Package hub shares upstream WebSocket topics between WebSocket clients and
// in-process subscribers.
package hub

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/ratelimit"
	"github.com/gorilla/websocket"
)

const (
	bufferSize         = 64
	maxTopicsPerClient = 128
	pingEvery          = 20 * time.Second
	readTimeout        = 60 * time.Second
	writeTimeout       = 5 * time.Second
)

type Hub struct {
	adapters *exchange.Registry
	metrics  *metrics.Collector
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	topics   map[string]*topic
	wg       sync.WaitGroup
	done     chan struct{}
}

type topic struct {
	cancel context.CancelFunc
	done   chan struct{}
	subs   map[chan *model.StreamMessage]int
}

func New(adapters *exchange.Registry, collector *metrics.Collector) *Hub {
	if collector == nil {
		collector = metrics.New()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Hub{adapters: adapters, metrics: collector, ctx: ctx, cancel: cancel, topics: make(map[string]*topic), done: make(chan struct{})}
}

// TopicKey identifies a normalized topic. Depth is a subscriber preference.
func TopicKey(sub exchange.WSSubscription) string {
	return fmt.Sprintf("%s:%s:%s:%s:%s", sub.Exchange, sub.Market, sub.Channel, sub.Symbol, sub.Interval)
}

func (h *Hub) normalize(sub exchange.WSSubscription) (exchange.WSSubscription, exchange.Adapter, error) {
	adapter, ok := h.adapters.Get(sub.Exchange)
	if !ok {
		return sub, nil, errors.New("exchange unavailable")
	}
	if sub.Market == "" {
		sub.Market = model.MarketSpot
	}
	symbol, _, err := exchange.ResolveSymbol(sub.Exchange, sub.Market, sub.Symbol)
	if err != nil {
		return sub, nil, err
	}
	sub.Symbol = symbol
	switch sub.Channel {
	case model.ChannelKline:
		if _, err := model.NormalizeInterval(sub.Exchange, sub.Market, sub.Interval); err != nil {
			return sub, nil, err
		}
	case model.ChannelTicker, model.ChannelOrderBook, model.ChannelFundingRate:
		sub.Interval = ""
		if sub.Channel == model.ChannelFundingRate && sub.Market != model.MarketPerp {
			return sub, nil, errors.New("funding_rate requires the perp market")
		}
	default:
		return sub, nil, errors.New("unsupported channel")
	}
	if sub.Depth < 0 {
		return sub, nil, errors.New("invalid depth")
	}
	if sub.Channel == model.ChannelOrderBook {
		maximum, defaultDepth := orderBookDepth(sub.Exchange)
		if sub.Depth > maximum {
			return sub, nil, fmt.Errorf("depth must be at most %d", maximum)
		}
		if sub.Depth == 0 {
			sub.Depth = defaultDepth
		}
	}
	return sub, adapter, nil
}

func orderBookDepth(ex model.Exchange) (maximum, defaultDepth int) {
	switch ex {
	case model.ExchangeBinance:
		return 20, 20
	case model.ExchangeBitget:
		return 15, 5
	default:
		return 400, 5
	}
}

// Subscribe returns a bounded stream of read-only messages and an idempotent
// unsubscribe function. Slow subscribers lose their oldest pending message.
func (h *Hub) Subscribe(sub exchange.WSSubscription) (<-chan *model.StreamMessage, func(), error) {
	sub, adapter, err := h.normalize(sub)
	if err != nil {
		return nil, nil, err
	}
	key := TopicKey(sub)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil {
		return nil, nil, errors.New("hub closed")
	}
	ch := make(chan *model.StreamMessage, bufferSize)
	t := h.topics[key]
	if t == nil || len(t.subs) == 0 {
		var retired <-chan struct{}
		if t != nil {
			retired = t.done
		}
		ctx, cancel := context.WithCancel(h.ctx)
		t = &topic{cancel: cancel, done: make(chan struct{}), subs: make(map[chan *model.StreamMessage]int)}
		h.topics[key] = t
		h.wg.Add(1)
		h.metrics.AddWSUpstreamSubscriptions(1)
		upstream := sub
		if sub.Channel == model.ChannelOrderBook {
			upstream.Depth, _ = orderBookDepth(sub.Exchange)
		}
		go h.runTopic(ctx, key, t, retired, adapter, upstream)
	}
	t.subs[ch] = sub.Depth
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if _, ok := t.subs[ch]; !ok {
			return
		}
		delete(t.subs, ch)
		close(ch)
		if len(t.subs) == 0 {
			h.metrics.AddWSUpstreamSubscriptions(-1)
			t.cancel()
		}
	}, nil
}

func (h *Hub) runTopic(ctx context.Context, key string, t *topic, retired <-chan struct{}, adapter exchange.Adapter, sub exchange.WSSubscription) {
	defer h.wg.Done()
	defer func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.topics[key] == t {
			delete(h.topics, key)
		}
		close(t.done)
	}()
	if retired != nil {
		<-retired
	}
	for attempt := 0; ctx.Err() == nil; attempt++ {
		received := false
		err := adapter.StreamWS(ctx, sub, func(message *model.StreamMessage) {
			if message == nil {
				return
			}
			if message.Type == model.StreamTypeData {
				received = true
			}
			if message.Type != model.StreamTypeAck {
				h.broadcast(t, message)
			}
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			h.broadcast(t, &model.StreamMessage{Type: model.StreamTypeError, Exchange: sub.Exchange, Market: sub.Market, Channel: sub.Channel,
				Symbol: sub.Symbol, Timestamp: time.Now().UnixMilli(), Error: "upstream stream disconnected"})
		}
		if received {
			attempt = 0
		}
		timer := time.NewTimer(ratelimit.Backoff(attempt, 100*time.Millisecond, 10*time.Second))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (h *Hub) broadcast(t *topic, message *model.StreamMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()
	book, hasBook := message.Data.(model.OrderBook)
	for ch, depth := range t.subs {
		out := message
		if hasBook && (len(book.Bids) > depth || len(book.Asks) > depth) {
			trimmed := book
			trimmed.Bids = book.Bids[:min(len(book.Bids), depth)]
			trimmed.Asks = book.Asks[:min(len(book.Asks), depth)]
			copy := *message
			copy.Data = trimmed
			out = &copy
		}
		sendLatest(ch, out)
	}
}

func sendLatest(ch chan *model.StreamMessage, msg *model.StreamMessage) {
	select {
	case ch <- msg:
		return
	default:
	}
	select {
	case <-ch:
	default:
	}
	select {
	case ch <- msg:
	default:
	}
}

type wireSubscription struct {
	Exchange model.Exchange   `json:"exchange"`
	Market   model.MarketType `json:"market"`
	Channel  model.Channel    `json:"channel"`
	Symbol   string           `json:"symbol"`
	Interval string           `json:"interval"`
	Depth    int              `json:"depth"`
}

type command struct {
	Op   string             `json:"op"`
	Args []wireSubscription `json:"args"`
}

func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	if h.ctx.Err() != nil {
		h.mu.Unlock()
		http.Error(w, "hub closed", http.StatusServiceUnavailable)
		return
	}
	h.wg.Add(1)
	h.mu.Unlock()
	defer h.wg.Done()

	upgrader := websocket.Upgrader{HandshakeTimeout: writeTimeout}
	conn, err := upgrader.Upgrade(w, r, w.Header())
	if err != nil {
		return
	}
	defer conn.Close()
	h.metrics.AddWSDownstreamClients(1)
	defer h.metrics.AddWSDownstreamClients(-1)
	ctx, cancel := context.WithCancel(h.ctx)
	stop := context.AfterFunc(ctx, func() {
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, ""), time.Now().Add(time.Second))
		_ = conn.Close()
	})
	defer stop()
	out := make(chan *model.StreamMessage, bufferSize)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer cancel()
		writeMessages(ctx, conn, out)
	}()
	type subscription struct {
		unsubscribe func()
		done        chan struct{}
	}
	active := make(map[string]subscription)
	defer func() {
		cancel()
		for _, sub := range active {
			sub.unsubscribe()
			<-sub.done
		}
		<-writerDone
	}()
	conn.SetReadLimit(64 << 10)
	refresh := func() error { return conn.SetReadDeadline(time.Now().Add(readTimeout)) }
	conn.SetPongHandler(func(string) error { return refresh() })
	if refresh() != nil {
		return
	}
	reply := func(kind, message string) {
		sendLatest(out, &model.StreamMessage{Type: kind, Timestamp: time.Now().UnixMilli(), Error: message})
	}
	for ctx.Err() == nil {
		var command command
		if err := conn.ReadJSON(&command); err != nil {
			return
		}
		switch command.Op {
		case "ping":
			reply(model.StreamTypePong, "")
			continue
		case "subscribe", "unsubscribe":
			if len(command.Args) == 0 || len(command.Args) > maxTopicsPerClient {
				reply(model.StreamTypeError, "invalid number of subscriptions")
				continue
			}
		default:
			reply(model.StreamTypeError, "unsupported operation")
			continue
		}
		for _, arg := range command.Args {
			sub, _, err := h.normalize(exchange.WSSubscription(arg))
			if err != nil {
				reply(model.StreamTypeError, err.Error())
				continue
			}
			key := TopicKey(sub)
			ack := &model.StreamMessage{Type: model.StreamTypeAck, Exchange: sub.Exchange, Market: sub.Market,
				Channel: sub.Channel, Symbol: sub.Symbol, Timestamp: time.Now().UnixMilli(),
				Data: map[string]string{"op": command.Op, "interval": sub.Interval}}
			if command.Op == "unsubscribe" {
				if previous, ok := active[key]; ok {
					previous.unsubscribe()
					<-previous.done
					delete(active, key)
				}
			} else if _, ok := active[key]; !ok {
				if len(active) >= maxTopicsPerClient {
					reply(model.StreamTypeError, "subscription limit reached")
					continue
				}
				ch, unsubscribe, err := h.Subscribe(sub)
				if err != nil {
					reply(model.StreamTypeError, err.Error())
					continue
				}
				done := make(chan struct{})
				active[key] = subscription{unsubscribe: unsubscribe, done: done}
				sendLatest(out, ack)
				go func() {
					defer close(done)
					for msg := range ch {
						sendLatest(out, msg)
					}
				}()
				continue
			}
			sendLatest(out, ack)
		}
	}
}

func writeMessages(ctx context.Context, conn *websocket.Conn, out <-chan *model.StreamMessage) {
	ticker := time.NewTicker(pingEvery)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)) != nil {
				return
			}
		case msg := <-out:
			if conn.SetWriteDeadline(time.Now().Add(writeTimeout)) != nil || conn.WriteJSON(msg) != nil {
				return
			}
		}
	}
}

func (h *Hub) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.ctx.Err() == nil {
		h.cancel()
		for _, t := range h.topics {
			if len(t.subs) > 0 {
				h.metrics.AddWSUpstreamSubscriptions(-1)
			}
			for ch := range t.subs {
				close(ch)
				delete(t.subs, ch)
			}
		}
		go func() {
			h.wg.Wait()
			close(h.done)
		}()
	}
	h.mu.Unlock()
	select {
	case <-h.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
