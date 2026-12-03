// Package pusher delivers gateway streams and polled market data to Server B.
package pusher

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/hub"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/ratelimit"
	"github.com/enher36/tickrelay/internal/security"
	"github.com/gorilla/websocket"
)

const deliveryTimeout = 10 * time.Second

type JobStatus struct {
	Name       string `json:"name"`
	Enabled    bool   `json:"enabled"`
	Mode       string `json:"mode"`
	SinkType   string `json:"sink_type"`
	Running    bool   `json:"running"`
	QueueDepth int    `json:"queue_depth"`
	Sent       uint64 `json:"sent"`
	Failed     uint64 `json:"failed"`
	Retried    uint64 `json:"retried"`
	Dropped    uint64 `json:"dropped"`
	LastSentAt int64  `json:"last_sent_at"`
	LastError  string `json:"last_error"`
}

type Engine struct {
	adapters  *exchange.Registry
	hub       *hub.Hub
	metrics   *metrics.Collector
	http      *http.Client
	jobs      []*job
	mu        sync.Mutex
	stopInput context.CancelFunc
	abort     context.CancelFunc
	done      chan struct{}
	stopped   bool
}

type job struct {
	cfg    config.PushJobConfig
	queue  chan *model.StreamMessage
	mu     sync.Mutex
	status JobStatus
}

func New(cfg config.PushConfig, adapters *exchange.Registry, streams *hub.Hub, collector *metrics.Collector) *Engine {
	e := &Engine{adapters: adapters, hub: streams, metrics: collector, done: make(chan struct{}), http: &http.Client{
		Timeout:       deliveryTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	for _, spec := range cfg.Jobs {
		j := &job{cfg: spec, status: JobStatus{Name: spec.Name, Enabled: cfg.Enabled && spec.Enabled, Mode: spec.Mode, SinkType: spec.SinkType}}
		if j.status.Enabled {
			j.queue = make(chan *model.StreamMessage, spec.QueueSize)
		}
		e.jobs = append(e.jobs, j)
	}
	return e
}

// Start starts each enabled job once. Cancellation of ctx aborts delivery.
func (e *Engine) Start(ctx context.Context) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopInput != nil || e.stopped {
		return
	}
	ctx, e.abort = context.WithCancel(ctx)
	input, stop := context.WithCancel(ctx)
	e.stopInput = stop
	var wg sync.WaitGroup
	for _, j := range e.jobs {
		if !j.status.Enabled {
			continue
		}
		j.mu.Lock()
		j.status.Running = true
		j.mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				j.mu.Lock()
				defer j.mu.Unlock()
				j.status.Running = false
			}()
			produced := make(chan struct{})
			go func() {
				defer close(produced)
				defer close(j.queue)
				e.produce(input, j)
			}()
			if j.cfg.SinkType == "reverse_ws" {
				e.reverseWS(ctx, j, produced)
			} else {
				e.webhook(ctx, j)
			}
			<-produced
		}()
	}
	go func() {
		wg.Wait()
		e.abort()
		close(e.done)
	}()
}

// Stop stops producers and lets sinks deliver queued items until ctx expires.
func (e *Engine) Stop(ctx context.Context) error {
	e.mu.Lock()
	if !e.stopped {
		e.stopped = true
		if e.stopInput == nil {
			close(e.done)
		} else {
			e.stopInput()
		}
	}
	abort := e.abort
	e.mu.Unlock()
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		if abort != nil {
			abort()
		}
		return ctx.Err()
	}
}

func (e *Engine) Status() []JobStatus {
	out := make([]JobStatus, 0, len(e.jobs))
	for _, j := range e.jobs {
		j.mu.Lock()
		status := j.status
		j.mu.Unlock()
		status.QueueDepth = len(j.queue)
		out = append(out, status)
	}
	return out
}

func (e *Engine) record(j *job, outcome metrics.PushOutcome, count int, message string) {
	j.mu.Lock()
	switch outcome {
	case metrics.PushSent:
		j.status.Sent += uint64(count)
		j.status.LastSentAt = time.Now().UnixMilli()
	case metrics.PushRetried:
		j.status.Retried += uint64(count)
	case metrics.PushDropped:
		j.status.Dropped += uint64(count)
	case metrics.PushFailed:
		j.status.Failed += uint64(count)
	}
	if message != "" {
		j.status.LastError = message
	}
	j.mu.Unlock()
	if e.metrics != nil {
		for i := 0; i < count; i++ {
			e.metrics.RecordPush(outcome)
		}
	}
}

func (e *Engine) produce(ctx context.Context, j *job) {
	spec := j.cfg
	enqueue := func(message *model.StreamMessage) {
		select {
		case j.queue <- message:
		default:
			e.record(j, metrics.PushDropped, 1, "")
		}
	}
	if spec.Mode == "ws" {
		ch, unsubscribe, err := e.hub.Subscribe(exchange.WSSubscription{Exchange: spec.Exchange, Market: spec.Market,
			Channel: spec.Channel, Symbol: spec.Symbol, Interval: spec.Interval, Depth: spec.Depth})
		if err != nil {
			e.record(j, metrics.PushFailed, 1, err.Error())
			return
		}
		defer unsubscribe()
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				switch msg.Type {
				case model.StreamTypeData:
					enqueue(msg)
				case model.StreamTypeError:
					e.record(j, "", 0, msg.Error)
				}
			}
		}
		return
	}

	adapter, ok := e.adapters.Get(spec.Exchange)
	if !ok {
		e.record(j, metrics.PushFailed, 1, "exchange unavailable")
		return
	}
	symbol, _, err := exchange.ResolveSymbol(spec.Exchange, spec.Market, spec.Symbol)
	if err != nil {
		e.record(j, metrics.PushFailed, 1, err.Error())
		return
	}
	ticker := time.NewTicker(time.Duration(spec.PollIntervalMs) * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var data any
		switch spec.Channel {
		case model.ChannelTicker:
			data, err = adapter.GetTicker(ctx, exchange.TickerQuery{Market: spec.Market, Symbol: symbol})
		case model.ChannelKline:
			var rows []model.Kline
			rows, err = adapter.GetKlines(ctx, exchange.KlineQuery{Market: spec.Market, Symbol: symbol, Interval: spec.Interval, Limit: 1})
			if len(rows) > 0 {
				data = rows[len(rows)-1]
			}
		case model.ChannelOrderBook:
			data, err = adapter.GetOrderBook(ctx, exchange.OrderBookQuery{Market: spec.Market, Symbol: symbol, Depth: spec.Depth})
		case model.ChannelFundingRate:
			var rows []model.FundingRate
			rows, err = adapter.GetFundingRate(ctx, exchange.FundingRateQuery{Market: spec.Market, Symbol: symbol})
			if len(rows) > 0 {
				data = rows[len(rows)-1]
			}
		}
		if err != nil {
			if ctx.Err() == nil {
				e.record(j, metrics.PushFailed, 1, "market poll failed")
			}
			continue
		}
		if data == nil {
			continue
		}
		enqueue(&model.StreamMessage{Type: model.StreamTypeData, Exchange: spec.Exchange, Market: spec.Market,
			Channel: spec.Channel, Symbol: symbol, Timestamp: time.Now().UnixMilli(), Data: data})
	}
}

func (e *Engine) webhook(ctx context.Context, j *job) {
	ticker := time.NewTicker(time.Duration(j.cfg.FlushIntervalMs) * time.Millisecond)
	defer ticker.Stop()
	batch := make([]*model.StreamMessage, 0, min(j.cfg.BatchSize, j.cfg.QueueSize))
	flush := func() {
		if len(batch) > 0 {
			e.sendBatch(ctx, j, batch)
			clear(batch)
			batch = batch[:0]
		}
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			flush()
		case item, ok := <-j.queue:
			if !ok {
				flush()
				return
			}
			batch = append(batch, item)
			if len(batch) == j.cfg.BatchSize {
				flush()
			}
		}
	}
}

func (e *Engine) sendBatch(ctx context.Context, j *job, items []*model.StreamMessage) {
	body, err := json.Marshal(struct {
		Job    string                 `json:"job"`
		SentAt int64                  `json:"sent_at"`
		Count  int                    `json:"count"`
		Items  []*model.StreamMessage `json:"items"`
	}{j.cfg.Name, time.Now().UnixMilli(), len(items), items})
	if err != nil {
		e.record(j, metrics.PushFailed, len(items), "could not encode push batch")
		return
	}
	if j.cfg.Gzip {
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		_, _ = writer.Write(body)
		_ = writer.Close()
		body = compressed.Bytes()
	}
	for attempt := 0; ctx.Err() == nil; attempt++ {
		if attempt > 0 {
			if !waitRetry(ctx, attempt-1) {
				return
			}
			e.record(j, metrics.PushRetried, 1, "")
		}
		retry, err := e.post(ctx, j.cfg, body)
		if err == nil {
			e.record(j, metrics.PushSent, len(items), "")
			return
		}
		if ctx.Err() != nil {
			return
		}
		if !retry || attempt >= j.cfg.MaxRetries {
			e.record(j, metrics.PushFailed, len(items), err.Error())
			return
		}
		e.record(j, "", 0, err.Error())
	}
}

func (e *Engine) post(ctx context.Context, cfg config.PushJobConfig, body []byte) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.TargetURL, bytes.NewReader(body))
	if err != nil {
		return false, errors.New("invalid webhook request")
	}
	req.Header = headers(cfg)
	req.Header.Set("Content-Type", "application/json")
	if cfg.Gzip {
		req.Header.Set("Content-Encoding", "gzip")
	} else {
		req.Header.Del("Content-Encoding")
	}
	if err := sign(req.Header, cfg.HMACSecret, req.Method, req.URL, body); err != nil {
		return false, err
	}
	resp, err := e.http.Do(req)
	if err != nil {
		return true, errors.New("webhook network error")
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32<<10))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}
	return resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500, fmt.Errorf("webhook HTTP %d", resp.StatusCode)
}

func headers(cfg config.PushJobConfig) http.Header {
	header := make(http.Header, len(cfg.Headers)+4)
	for key, value := range cfg.Headers {
		header.Set(key, value)
	}
	return header
}

func sign(header http.Header, secret, method string, u *url.URL, body []byte) error {
	if secret == "" {
		return nil
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return errors.New("could not generate push nonce")
	}
	ts, nonce := strconv.FormatInt(time.Now().Unix(), 10), hex.EncodeToString(random[:])
	path := u.EscapedPath()
	if path == "" {
		path = "/"
	}
	header.Set(security.HeaderTimestamp, ts)
	header.Set(security.HeaderNonce, nonce)
	header.Set(security.HeaderSignature, security.ComputeSignature(secret, method, path, u.RawQuery, ts, nonce, body))
	return nil
}

func waitRetry(ctx context.Context, attempt int) bool {
	timer := time.NewTimer(ratelimit.Backoff(attempt, 100*time.Millisecond, 10*time.Second))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

func (e *Engine) reverseWS(ctx context.Context, j *job, produced <-chan struct{}) {
	endpoint, err := url.Parse(j.cfg.TargetURL)
	if err != nil {
		e.record(j, metrics.PushFailed, 1, "invalid reverse websocket target")
		<-produced
		return
	}
	var pending *model.StreamMessage
	for attempt := 0; ctx.Err() == nil; attempt++ {
		if pending == nil {
			select {
			case <-produced:
				var ok bool
				pending, ok = <-j.queue
				if !ok {
					return
				}
			default:
			}
		}
		if attempt > 0 {
			if !waitRetry(ctx, attempt-1) {
				return
			}
			e.record(j, metrics.PushRetried, 1, "")
		}
		header := headers(j.cfg)
		if err := sign(header, j.cfg.HMACSecret, http.MethodGet, endpoint, nil); err != nil {
			e.record(j, metrics.PushFailed, 1, err.Error())
			continue
		}
		conn, resp, err := dialReverseWS(ctx, endpoint.String(), header)
		if err != nil {
			message := "reverse websocket handshake failed"
			if resp != nil {
				_ = resp.Body.Close()
				message = fmt.Sprintf("reverse websocket HTTP %d", resp.StatusCode)
			}
			if ctx.Err() == nil {
				e.record(j, metrics.PushFailed, 1, message)
			}
			continue
		}
		start := time.Now()
		var sent bool
		pending, sent, err = e.deliverWS(ctx, j, conn, pending)
		if err == nil || ctx.Err() != nil {
			return
		}
		e.record(j, metrics.PushFailed, 1, err.Error())
		if sent || time.Since(start) >= 20*time.Second {
			attempt = 0
		}
	}
}

func dialReverseWS(ctx context.Context, endpoint string, header http.Header) (*websocket.Conn, *http.Response, error) {
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = deliveryTimeout
	network := &net.Dialer{}
	var stop func() bool
	dialer.NetDialContext = func(handshakeCtx context.Context, networkName, addr string) (net.Conn, error) {
		conn, err := network.DialContext(handshakeCtx, networkName, addr)
		if err == nil {
			stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
		}
		return conn, err
	}
	conn, resp, err := dialer.DialContext(ctx, endpoint, header)
	if stop != nil {
		stop()
	}
	return conn, resp, err
}

func (e *Engine) deliverWS(ctx context.Context, j *job, conn *websocket.Conn, pending *model.StreamMessage) (*model.StreamMessage, bool, error) {
	disconnected := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer func() {
		stop()
		_ = conn.Close()
		<-disconnected
	}()
	conn.SetReadLimit(64 << 10)
	refresh := func() error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) }
	_ = refresh()
	conn.SetPongHandler(func(string) error { return refresh() })
	go func() {
		defer close(disconnected)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				_ = conn.Close()
				return
			}
		}
	}()

	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	sent := false
	for ctx.Err() == nil {
		if pending == nil {
			select {
			case <-ctx.Done():
				return nil, sent, nil
			case <-disconnected:
				return nil, sent, errors.New("reverse websocket disconnected")
			case <-ticker.C:
				if conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(deliveryTimeout)) != nil {
					return nil, sent, errors.New("reverse websocket ping failed")
				}
				continue
			case item, ok := <-j.queue:
				if !ok {
					_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
					return nil, sent, nil
				}
				pending = item
			}
		}
		_ = conn.SetWriteDeadline(time.Now().Add(deliveryTimeout))
		if conn.WriteJSON(pending) != nil {
			return pending, sent, errors.New("reverse websocket write failed")
		}
		e.record(j, metrics.PushSent, 1, "")
		sent, pending = true, nil
	}
	return pending, sent, nil
}
