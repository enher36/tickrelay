package exchange

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/metrics"
	"github.com/enher36/tickrelay/internal/model"
)

func testClient(t *testing.T, proxy string, collector *metrics.Collector) *HTTPClient {
	t.Helper()
	cfg := config.Default().Outbound
	cfg.ProxyURL = proxy
	cfg.RetryBaseBackoffMs = 1
	client, err := NewHTTPClient(cfg, nil, collector)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func TestHTTPRetryAndMetrics(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/prefix/ticker" || r.URL.Query().Get("symbol") != "BTC+USDT" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		switch requests.Add(1) {
		case 1:
			http.Error(w, "unavailable", 503)
		case 2:
			w.Header().Set("Retry-After", "0")
			http.Error(w, "rate limited", 429)
		default:
			fmt.Fprint(w, `{"last":42}`)
		}
	}))
	defer server.Close()
	collector := metrics.New()
	client := testClient(t, "", collector)
	var value struct{ Last int }
	if err := client.GetJSON(context.Background(), model.ExchangeOKX, server.URL+"/prefix", "/ticker",
		url.Values{"symbol": {"BTC+USDT"}}, &value); err != nil || value.Last != 42 {
		t.Fatalf("value = %+v, %v", value, err)
	}
	stats := collector.Snapshot().UpstreamRequests
	if len(stats) != 1 || stats[0].Count != 3 || stats[0].Errors != 2 || stats[0].Endpoint != "/ticker" || stats[0].TotalLatencyMs <= 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestHTTPRetryOnTruncatedResponse(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Content-Length", "20")
			fmt.Fprint(w, `{"n":`)
			return
		}
		fmt.Fprint(w, `{"n":1}`)
	}))
	defer server.Close()
	var value map[string]int
	if err := testClient(t, "", nil).GetJSON(context.Background(), model.ExchangeBinance, server.URL, "/depth", nil, &value); err != nil ||
		value["n"] != 1 || requests.Load() != 2 {
		t.Fatalf("value = %+v, attempts = %d, err = %v", value, requests.Load(), err)
	}
}

func TestHTTPProxyAndUpstreamErrors(t *testing.T) {
	var requests atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Host != "origin.invalid" {
			t.Errorf("proxy did not receive absolute URL: %s", r.URL)
		}
		if r.URL.Path == "/app" {
			fmt.Fprint(w, `{"code":"51000","msg":"parameter error","data":[]}`)
			return
		}
		w.WriteHeader(400)
		fmt.Fprint(w, `{"code":-1121,"msg":"Invalid symbol."}`)
	}))
	defer proxy.Close()
	collector := metrics.New()
	c := testClient(t, proxy.URL, collector)
	var out any
	err := c.GetJSON(context.Background(), model.ExchangeBinance, "http://origin.invalid", "/ticker", nil, &out)
	var upstream *UpstreamError
	if !errors.As(err, &upstream) || upstream.StatusCode != 400 || upstream.Code != "-1121" ||
		upstream.Retryable || upstream.Message != "Invalid symbol." || requests.Load() != 1 {
		t.Fatalf("unexpected upstream error: %+v", upstream)
	}
	err = c.GetEnvelope(context.Background(), model.ExchangeOKX, "http://origin.invalid", "/app", nil, "0", &out)
	if !errors.As(err, &upstream) || upstream.StatusCode != 200 || upstream.Code != "51000" ||
		upstream.Exchange != model.ExchangeOKX || requests.Load() != 2 {
		t.Fatalf("unexpected application error: %+v", upstream)
	}
	snapshot := collector.Snapshot()
	if snapshot.UpstreamRequests[0].Errors != 1 || snapshot.UpstreamRequests[1].Errors != 1 {
		t.Fatalf("errors missing in snapshot: %+v", snapshot)
	}
}

func TestRetryAfterAndCancellation(t *testing.T) {
	now := time.Unix(1700000000, 0)
	if retryAfter("3", now) != 3*time.Second ||
		retryAfter(now.Add(time.Minute).UTC().Format(http.TimeFormat), now) != time.Minute ||
		retryAfter(now.Add(-time.Minute).UTC().Format(http.TimeFormat), now) != 0 ||
		retryAfter("bad", now) != 0 {
		t.Fatal("unexpected Retry-After duration")
	}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(429)
	}))
	defer server.Close()
	c := testClient(t, "", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	var out any
	if err := c.GetJSON(ctx, model.ExchangeBitget, server.URL, "/slow", nil, &out); !errors.Is(err, context.DeadlineExceeded) ||
		requests.Load() != 1 {
		t.Fatalf("attempts = %d, err = %v", requests.Load(), err)
	}
}

type namedAdapter struct {
	Adapter
	name model.Exchange
}

func (a namedAdapter) Name() model.Exchange { return a.name }

func TestAdapterRegistry(t *testing.T) {
	bitget, okx := namedAdapter{name: model.ExchangeBitget}, namedAdapter{name: model.ExchangeOKX}
	r := NewRegistry(okx, nil, bitget)
	if got, ok := r.Get(model.ExchangeOKX); !ok || got != okx {
		t.Fatalf("Get(OKX) = %v, %t", got, ok)
	}
	if _, ok := r.Get(model.ExchangeBinance); ok {
		t.Fatal("disabled adapter registered")
	}
	if got := r.EnabledExchanges(); !reflect.DeepEqual(got, []model.Exchange{model.ExchangeBitget, model.ExchangeOKX}) {
		t.Fatalf("enabled = %v", got)
	}
	if all := r.All(); len(all) != 2 || all[0] != bitget || all[1] != okx {
		t.Fatalf("all = %v", all)
	}
}
