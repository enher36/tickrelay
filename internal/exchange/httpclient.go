package exchange

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/enher36/tickrelay/internal/ratelimit"
	"github.com/gorilla/websocket"
)

const maxUpstreamBody = 16 << 20

type UpstreamError struct {
	Exchange   model.Exchange
	Endpoint   string
	StatusCode int
	Code       string
	Message    string
	RetryAfter time.Duration
	Retryable  bool
	Err        error
}

func (e *UpstreamError) Error() string {
	description := e.Message
	if description == "" && e.Err != nil {
		description = e.Err.Error()
	}
	if e.Code != "" {
		description = e.Code + ": " + description
	}
	if e.StatusCode != 0 {
		return fmt.Sprintf("%s %s (HTTP %d): %s", e.Exchange, e.Endpoint, e.StatusCode, description)
	}
	return fmt.Sprintf("%s %s: %s", e.Exchange, e.Endpoint, description)
}

func (e *UpstreamError) Unwrap() error {
	return e.Err
}

type HTTPClient struct {
	client    *http.Client
	transport *http.Transport
	ws        websocket.Dialer
	limiter   *ratelimit.Registry
	metrics   *metrics.Collector
	retries   int
	backoff   time.Duration
}

func NewHTTPClient(cfg config.OutboundConfig, limiter *ratelimit.Registry, collector *metrics.Collector) (*HTTPClient, error) {
	timeout := time.Duration(cfg.TimeoutSec) * time.Second
	backoff := time.Duration(cfg.RetryBaseBackoffMs) * time.Millisecond
	if timeout <= 0 || cfg.MaxIdleConns <= 0 || cfg.MaxRetries < 0 || backoff <= 0 {
		return nil, errors.New("invalid outbound client settings")
	}
	dialer := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext: dialer.DialContext, ForceAttemptHTTP2: true,
		MaxIdleConns: cfg.MaxIdleConns, MaxIdleConnsPerHost: min(32, cfg.MaxIdleConns),
		IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: timeout,
		ResponseHeaderTimeout: timeout, ExpectContinueTimeout: time.Second,
	}
	ws := websocket.Dialer{HandshakeTimeout: timeout, NetDialContext: dialer.DialContext}
	if cfg.ProxyURL != "" {
		proxy, err := url.Parse(cfg.ProxyURL)
		if err != nil || proxy.Hostname() == "" {
			return nil, errors.New("invalid outbound proxy URL")
		}
		wsProxy := *proxy
		switch proxy.Scheme {
		case "http":
		case "socks5", "socks5h":
			wsProxy.Scheme = "socks5"
			if wsProxy.Port() == "" {
				wsProxy.Host = net.JoinHostPort(proxy.Hostname(), "1080")
			}
		case "https":
			// Gorilla's CONNECT implementation handles HTTP. Wrap the connection to the proxy in TLS.
			wsProxy.Scheme = "http"
			if wsProxy.Port() == "" {
				wsProxy.Host = net.JoinHostPort(proxy.Hostname(), "443")
			}
			tlsDialer := &tls.Dialer{
				NetDialer: dialer,
				Config:    &tls.Config{ServerName: proxy.Hostname(), MinVersion: tls.VersionTLS12},
			}
			ws.NetDialContext = tlsDialer.DialContext
		default:
			return nil, errors.New("unsupported outbound proxy scheme")
		}
		transport.Proxy = http.ProxyURL(proxy)
		ws.Proxy = http.ProxyURL(&wsProxy)
	}
	return &HTTPClient{
		client: &http.Client{
			Transport: transport, Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		transport: transport, ws: ws, limiter: limiter, metrics: collector,
		retries: cfg.MaxRetries, backoff: backoff,
	}, nil
}

// Transport exposes the shared pool for callers that need raw HTTP responses.
func (c *HTTPClient) Transport() http.RoundTripper { return c.transport }

func (c *HTTPClient) CloseIdleConnections() { c.transport.CloseIdleConnections() }

func (c *HTTPClient) GetJSON(ctx context.Context, ex model.Exchange, base, endpoint string, query url.Values, dest any) error {
	return c.get(ctx, ex, base, endpoint, query, func(body []byte) error {
		return json.Unmarshal(body, dest)
	})
}

// GetEnvelope decodes exchanges that use a code/message/data envelope.
func (c *HTTPClient) GetEnvelope(ctx context.Context, ex model.Exchange, base, endpoint string, query url.Values, successCode string, dest any) error {
	return c.get(ctx, ex, base, endpoint, query, func(body []byte) error {
		var result struct {
			Code string          `json:"code"`
			Msg  string          `json:"msg"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			return err
		}
		if result.Code != successCode {
			return &UpstreamError{Code: result.Code, Message: result.Msg}
		}
		return json.Unmarshal(result.Data, dest)
	})
}

func (c *HTTPClient) get(ctx context.Context, ex model.Exchange, base, endpoint string, query url.Values, decode func([]byte) error) error {
	target, err := url.JoinPath(base, endpoint)
	if err != nil {
		return &UpstreamError{Exchange: ex, Endpoint: endpoint, Err: err}
	}
	u, err := url.Parse(target)
	if err != nil {
		return &UpstreamError{Exchange: ex, Endpoint: endpoint, Err: err}
	}
	u.RawQuery = query.Encode()
	for attempt := 0; ; attempt++ {
		if err := c.limiter.Wait(ctx, ex); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return &UpstreamError{Exchange: ex, Endpoint: endpoint, Err: err}
		}
		req.Header.Set("Accept", "application/json")
		start := time.Now()
		failure := c.attempt(req, decode)
		if c.metrics != nil {
			c.metrics.RecordUpstream(ex, endpoint, time.Since(start), failure != nil)
		}
		if failure == nil {
			return nil
		}
		failure.Exchange, failure.Endpoint = ex, endpoint
		if err := ctx.Err(); err != nil {
			return err
		}
		if !failure.Retryable || attempt >= c.retries {
			return failure
		}
		delay := max(failure.RetryAfter, ratelimit.Backoff(attempt, c.backoff, 30*time.Second))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *HTTPClient) attempt(req *http.Request, decode func([]byte) error) *UpstreamError {
	resp, err := c.client.Do(req)
	if err != nil {
		return &UpstreamError{Err: err, Retryable: transientNetworkError(err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return responseError(resp, body)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBody+1))
	if err != nil {
		return &UpstreamError{StatusCode: resp.StatusCode, Err: err, Retryable: transientNetworkError(err)}
	}
	if len(body) > maxUpstreamBody {
		return &UpstreamError{StatusCode: resp.StatusCode, Message: "response body exceeds size limit"}
	}
	if err := decode(body); err != nil {
		var failure *UpstreamError
		if errors.As(err, &failure) {
			failure.StatusCode = resp.StatusCode
			return failure
		}
		return &UpstreamError{StatusCode: resp.StatusCode, Message: "invalid JSON response", Err: err}
	}
	return nil
}

func responseError(resp *http.Response, body []byte) *UpstreamError {
	var payload struct {
		Code json.RawMessage `json:"code"`
		Msg  string          `json:"msg"`
	}
	failure := &UpstreamError{
		StatusCode: resp.StatusCode, Message: http.StatusText(resp.StatusCode),
		Retryable:  resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500,
		RetryAfter: retryAfter(resp.Header.Get("Retry-After"), time.Now()),
	}
	if json.Unmarshal(body, &payload) == nil {
		failure.Code = strings.Trim(string(payload.Code), "\"")
		if payload.Msg != "" {
			failure.Message = payload.Msg
		}
	}
	return failure
}

func transientNetworkError(err error) bool {
	var nerr net.Error
	return (errors.As(err, &nerr) && (nerr.Timeout() || nerr.Temporary())) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EPIPE)
}

func retryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, uint64((1<<63-1)/time.Second))) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(0, at.Sub(now))
	}
	return 0
}
