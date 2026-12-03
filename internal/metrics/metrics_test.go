package metrics

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/model"
)

func TestSnapshotAndPrometheus(t *testing.T) {
	c := New()
	const route = "/quoted\"\\\nroute"
	c.RecordHTTP("GET", route, 200)
	c.RecordHTTP("GET", route, 200)
	c.RecordUpstream(model.ExchangeOKX, "/ticker", 1250*time.Microsecond, true)
	c.RecordUpstream(model.ExchangeOKX, "/ticker", time.Millisecond, false)
	c.RecordCache(true)
	c.RecordCache(false)
	c.RecordProxy()
	c.AddWSDownstreamClients(2)
	c.AddWSDownstreamClients(-1)
	c.AddWSUpstreamSubscriptions(3)
	for _, result := range []PushOutcome{PushSent, PushFailed, PushDropped, PushRetried} {
		c.RecordPush(result)
	}
	s := c.Snapshot()
	if len(s.HTTPRequests) != 1 || s.HTTPRequests[0].Count != 2 || len(s.UpstreamRequests) != 1 ||
		s.UpstreamRequests[0].Errors != 1 || s.UpstreamRequests[0].TotalLatencyMs != 2.25 ||
		s.CacheHits != 1 || s.CacheMisses != 1 || s.ProxyRequests != 1 || s.WSDownstreamClients != 1 ||
		s.WSUpstreamSubscriptions != 3 || s.Push != (PushStats{Sent: 1, Failed: 1, Dropped: 1, Retried: 1}) {
		t.Fatalf("snapshot = %+v", s)
	}
	if _, err := json.Marshal(s); err != nil {
		t.Fatal(err)
	}
	s.HTTPRequests[0].Count = 0
	if c.Snapshot().HTTPRequests[0].Count != 2 {
		t.Fatal("snapshot mutated collector state")
	}
	w := httptest.NewRecorder()
	c.PrometheusHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if got := w.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	for _, want := range []string{
		`tickrelay_http_requests_total{method="GET",route="/quoted\"\\\nroute",status="200"} 2`,
		`tickrelay_upstream_latency_milliseconds_total{exchange="okx",endpoint="/ticker"} 2.25`,
		`# TYPE tickrelay_ws_upstream_subscriptions gauge`,
		`tickrelay_push_deliveries_total{result="dropped"} 1`,
	} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s in output:\n%s", want, w.Body.String())
		}
	}
}

func TestConcurrentRecords(t *testing.T) {
	var c Collector
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				c.RecordHTTP("GET", "/", 200)
				c.RecordUpstream(model.ExchangeBinance, "/test", time.Millisecond, false)
				_ = c.Snapshot()
			}
		}()
	}
	wg.Wait()
	s := c.Snapshot()
	if s.HTTPRequests[0].Count != 400 || s.UpstreamRequests[0].Count != 400 {
		t.Fatalf("missed concurrent records: %+v", s)
	}
}
