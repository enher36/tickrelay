// Package client is the Go SDK for Server B.
package client

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	headerAPIKey    = "X-API-Key"
	headerTimestamp = "X-Timestamp"
	headerNonce     = "X-Nonce"
	headerSignature = "X-Signature"
)

type Options struct {
	BaseURL    string
	APIKey     string
	HMACSecret string
	UseHMAC    bool
	HTTPClient *http.Client
	Timeout    time.Duration
	WSBaseURL  string
}

type Client struct {
	base, wsBase *url.URL
	key, secret  string
	useHMAC      bool
	http         *http.Client
	wsTimeout    time.Duration
}

func New(opts Options) (*Client, error) {
	base, err := parseBase(opts.BaseURL, "http", "https")
	if err != nil {
		return nil, fmt.Errorf("BaseURL: %w", err)
	}
	wsBase := *base
	if base.Scheme == "https" {
		wsBase.Scheme = "wss"
	} else {
		wsBase.Scheme = "ws"
	}
	if opts.WSBaseURL != "" {
		parsed, err := parseBase(opts.WSBaseURL, "ws", "wss")
		if err != nil {
			return nil, fmt.Errorf("WSBaseURL: %w", err)
		}
		wsBase = *parsed
	}
	if opts.UseHMAC && opts.HMACSecret == "" {
		return nil, errors.New("UseHMAC requires HMACSecret")
	}
	httpClient := http.Client{Timeout: 15 * time.Second}
	if opts.HTTPClient != nil {
		httpClient = *opts.HTTPClient
	}
	if opts.Timeout > 0 {
		httpClient.Timeout = opts.Timeout
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	wsTimeout := httpClient.Timeout
	if wsTimeout <= 0 {
		wsTimeout = 15 * time.Second
	}
	return &Client{base: base, wsBase: &wsBase, key: opts.APIKey, secret: opts.HMACSecret, useHMAC: opts.UseHMAC,
		http: &httpClient, wsTimeout: wsTimeout}, nil
}

func parseBase(raw, first, second string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != first && u.Scheme != second) || u.User != nil || u.Fragment != "" {
		return nil, fmt.Errorf("expected a %s or %s base URL", first, second)
	}
	return u, nil
}

func endpoint(base *url.URL, escapedPath, rawQuery string) (*url.URL, error) {
	u := *base
	u.RawPath = strings.TrimRight(base.EscapedPath(), "/") + escapedPath
	var err error
	u.Path, err = url.PathUnescape(u.RawPath)
	if err != nil {
		return nil, err
	}
	if rawQuery != "" && u.RawQuery != "" {
		u.RawQuery += "&"
	}
	u.RawQuery += rawQuery
	return &u, nil
}

func signatureDigest(secret, method, path, rawQuery, ts, nonce string, body []byte) []byte {
	hash := sha256.Sum256(body)
	canonical := strings.Join([]string{strings.ToUpper(method), path, rawQuery, ts, nonce, hex.EncodeToString(hash[:])}, "\n")
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(mac, canonical)
	return mac.Sum(nil)
}

func (c *Client) authorize(header http.Header, method string, u *url.URL, body []byte) error {
	if c.key != "" {
		header.Set(headerAPIKey, c.key)
	}
	if !c.useHMAC {
		return nil
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return err
	}
	ts, nonce := strconv.FormatInt(time.Now().Unix(), 10), hex.EncodeToString(random[:])
	header.Set(headerTimestamp, ts)
	header.Set(headerNonce, nonce)
	header.Set(headerSignature, hex.EncodeToString(signatureDigest(c.secret, method, u.EscapedPath(), u.RawQuery, ts, nonce, body)))
	return nil
}

func (c *Client) request(ctx context.Context, method, path, rawQuery string, header http.Header, body []byte) (*http.Response, error) {
	u, err := endpoint(c.base, path, rawQuery)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if header != nil {
		req.Header = header.Clone()
	}
	if err := c.authorize(req.Header, req.Method, req.URL, body); err != nil {
		return nil, err
	}
	return c.http.Do(req)
}

type HTTPError struct {
	StatusCode int
	Message    string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("gateway HTTP %d: %s", e.StatusCode, e.Message)
}

func getJSON[T any](ctx context.Context, c *Client, path string, q url.Values) (T, error) {
	var out T
	resp, err := c.request(ctx, http.MethodGet, path, q.Encode(), nil, nil)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var envelope struct{ Message string }
		if json.Unmarshal(data, &envelope) != nil || envelope.Message == "" {
			envelope.Message = strings.TrimSpace(string(data))
		}
		return out, &HTTPError{StatusCode: resp.StatusCode, Message: envelope.Message}
	}
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

func (q MarketQuery) values() url.Values {
	values := url.Values{"exchange": {q.Exchange}, "symbol": {q.Symbol}}
	if q.Market != "" {
		values.Set("market", q.Market)
	}
	if q.NoCache {
		values.Set("nocache", "true")
	}
	return values
}

func setNumber(q url.Values, key string, n int64) {
	if n != 0 {
		q.Set(key, strconv.FormatInt(n, 10))
	}
}

func (c *Client) Health(ctx context.Context) (HealthStatus, error) {
	return getJSON[HealthStatus](ctx, c, "/healthz", nil)
}

func (c *Client) GetTicker(ctx context.Context, q MarketQuery) (APIResponse[Ticker], error) {
	return getJSON[APIResponse[Ticker]](ctx, c, "/api/v1/market/ticker", q.values())
}

func (c *Client) GetAllTickers(ctx context.Context, q MarketQuery) (APIResponse[AggregatedTickers], error) {
	q.Exchange = "all"
	return getJSON[APIResponse[AggregatedTickers]](ctx, c, "/api/v1/market/ticker", q.values())
}

func (c *Client) GetKlines(ctx context.Context, q MarketQuery, opts KlineOptions) (APIResponse[[]Kline], error) {
	params := q.values()
	params.Set("interval", opts.Interval)
	setNumber(params, "start_time", opts.StartTime)
	setNumber(params, "end_time", opts.EndTime)
	setNumber(params, "limit", int64(opts.Limit))
	return getJSON[APIResponse[[]Kline]](ctx, c, "/api/v1/market/klines", params)
}

func (c *Client) GetOrderBook(ctx context.Context, q MarketQuery, depth int) (APIResponse[OrderBook], error) {
	params := q.values()
	setNumber(params, "depth", int64(depth))
	return getJSON[APIResponse[OrderBook]](ctx, c, "/api/v1/market/orderbook", params)
}

func (c *Client) GetFundingRate(ctx context.Context, q MarketQuery, opts FundingRateOptions) (APIResponse[[]FundingRate], error) {
	params := q.values()
	if opts.History {
		params.Set("history", "true")
	}
	setNumber(params, "limit", int64(opts.Limit))
	return getJSON[APIResponse[[]FundingRate]](ctx, c, "/api/v1/market/funding-rate", params)
}

func (c *Client) GetPushStatus(ctx context.Context) (APIResponse[[]PushJobStatus], error) {
	return getJSON[APIResponse[[]PushJobStatus]](ctx, c, "/api/v1/push/status", nil)
}

// ProxyRequest relays an escaped path and the exact raw query string. The caller
// owns the response body, including for non-2xx responses.
func (c *Client) ProxyRequest(ctx context.Context, method, exchange, scope, path, rawQuery string, header http.Header, body []byte) (*http.Response, error) {
	route := "/api/v1/proxy/" + url.PathEscape(exchange) + "/" + url.PathEscape(scope) + "/" + strings.TrimPrefix(path, "/")
	return c.request(ctx, method, route, rawQuery, header, body)
}

// Stream reconnects and resubscribes after transient failures. Return an error
// from handler to end the stream, or cancel ctx to interrupt network activity.
func (c *Client) Stream(ctx context.Context, subs []Subscription, handler func(*StreamMessage) error) error {
	if len(subs) == 0 || len(subs) > 128 || handler == nil {
		return errors.New("Stream requires 1–128 subscriptions and a handler")
	}
	u, err := endpoint(c.wsBase, "/ws/v1/stream", "")
	if err != nil {
		return err
	}
	delay := 100 * time.Millisecond
	for ctx.Err() == nil {
		header := make(http.Header)
		if err := c.authorize(header, http.MethodGet, u, nil); err != nil {
			return err
		}
		conn, resp, err := dialStream(ctx, u.String(), header, c.wsTimeout)
		if err == nil {
			start := time.Now()
			if err := readStream(ctx, conn, subs, handler); err != nil {
				return err
			}
			if time.Since(start) >= 20*time.Second {
				delay = 100 * time.Millisecond
			}
		} else if resp != nil {
			_ = resp.Body.Close()
			if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
				return &HTTPError{StatusCode: resp.StatusCode, Message: http.StatusText(resp.StatusCode)}
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 10*time.Second)
	}
	return ctx.Err()
}

func dialStream(ctx context.Context, endpoint string, header http.Header, timeout time.Duration) (*websocket.Conn, *http.Response, error) {
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = timeout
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

func readStream(ctx context.Context, conn *websocket.Conn, subs []Subscription, handler func(*StreamMessage) error) error {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if conn.WriteJSON(struct {
		Op   string         `json:"op"`
		Args []Subscription `json:"args"`
	}{"subscribe", subs}) != nil {
		return nil
	}
	conn.SetReadLimit(16 << 20)
	refresh := func() error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) }
	_ = refresh()
	conn.SetPongHandler(func(string) error { return refresh() })
	done, exited := make(chan struct{}), make(chan struct{})
	defer func() {
		close(done)
		_ = conn.Close()
		<-exited
	}()
	go func() {
		defer close(exited)
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)) != nil {
					_ = conn.Close()
					return
				}
			}
		}
	}()
	for ctx.Err() == nil {
		var message StreamMessage
		if conn.ReadJSON(&message) != nil {
			return nil
		}
		if err := handler(&message); err != nil {
			return err
		}
	}
	return nil
}
