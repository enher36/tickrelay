// Package metrics collects bounded-label gateway telemetry.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/enher36/tickrelay/internal/model"
)

type HTTPStats struct {
	Method string `json:"method"`
	Route  string `json:"route"`
	Status int    `json:"status"`
	Count  uint64 `json:"count"`
}

type UpstreamStats struct {
	Exchange       model.Exchange `json:"exchange"`
	Endpoint       string         `json:"endpoint"`
	Count          uint64         `json:"count"`
	Errors         uint64         `json:"errors"`
	TotalLatencyMs float64        `json:"total_latency_ms"`
}

type PushStats struct {
	Sent    uint64 `json:"sent"`
	Failed  uint64 `json:"failed"`
	Dropped uint64 `json:"dropped"`
	Retried uint64 `json:"retried"`
}

type MetricsSnapshot struct {
	HTTPRequests            []HTTPStats     `json:"http_requests"`
	UpstreamRequests        []UpstreamStats `json:"upstream_requests"`
	CacheHits               uint64          `json:"cache_hits"`
	CacheMisses             uint64          `json:"cache_misses"`
	WSDownstreamClients     int64           `json:"ws_downstream_clients"`
	WSUpstreamSubscriptions int64           `json:"ws_upstream_subscriptions"`
	ProxyRequests           uint64          `json:"proxy_requests"`
	Push                    PushStats       `json:"push"`
}

type httpKey struct {
	method, route string
	status        int
}

type upstreamKey struct {
	exchange model.Exchange
	endpoint string
}

type upstreamValue struct {
	count, errors uint64
	milliseconds  float64
}

type Collector struct {
	mu       sync.Mutex
	http     map[httpKey]uint64
	upstream map[upstreamKey]upstreamValue
	totals   MetricsSnapshot
}

func New() *Collector {
	return &Collector{}
}

// RecordHTTP expects a route template or a fixed route name.
func (c *Collector) RecordHTTP(method, route string, status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.http == nil {
		c.http = make(map[httpKey]uint64)
	}
	c.http[httpKey{method, route, status}]++
}

// RecordUpstream records one attempt. Endpoint should be a fixed path without a query.
func (c *Collector) RecordUpstream(ex model.Exchange, endpoint string, elapsed time.Duration, failed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.upstream == nil {
		c.upstream = make(map[upstreamKey]upstreamValue)
	}
	key := upstreamKey{ex, endpoint}
	value := c.upstream[key]
	value.count++
	if failed {
		value.errors++
	}
	value.milliseconds += float64(max(elapsed, 0)) / float64(time.Millisecond)
	c.upstream[key] = value
}

func (c *Collector) RecordCache(hit bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if hit {
		c.totals.CacheHits++
	} else {
		c.totals.CacheMisses++
	}
}

func (c *Collector) AddWSDownstreamClients(delta int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.WSDownstreamClients = max(0, c.totals.WSDownstreamClients+delta)
}

func (c *Collector) AddWSUpstreamSubscriptions(delta int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.WSUpstreamSubscriptions = max(0, c.totals.WSUpstreamSubscriptions+delta)
}

func (c *Collector) RecordProxy() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.ProxyRequests++
}

type PushOutcome string

const (
	PushSent    PushOutcome = "sent"
	PushFailed  PushOutcome = "failed"
	PushDropped PushOutcome = "dropped"
	PushRetried PushOutcome = "retried"
)

func (c *Collector) RecordPush(outcome PushOutcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch outcome {
	case PushSent:
		c.totals.Push.Sent++
	case PushFailed:
		c.totals.Push.Failed++
	case PushDropped:
		c.totals.Push.Dropped++
	case PushRetried:
		c.totals.Push.Retried++
	}
}

func (c *Collector) Snapshot() MetricsSnapshot {
	c.mu.Lock()
	snapshot := c.totals
	snapshot.HTTPRequests = make([]HTTPStats, 0, len(c.http))
	for key, count := range c.http {
		snapshot.HTTPRequests = append(snapshot.HTTPRequests, HTTPStats{key.method, key.route, key.status, count})
	}
	snapshot.UpstreamRequests = make([]UpstreamStats, 0, len(c.upstream))
	for key, value := range c.upstream {
		snapshot.UpstreamRequests = append(snapshot.UpstreamRequests, UpstreamStats{
			key.exchange, key.endpoint, value.count, value.errors, value.milliseconds,
		})
	}
	c.mu.Unlock()
	sort.Slice(snapshot.HTTPRequests, func(i, j int) bool {
		a, b := snapshot.HTTPRequests[i], snapshot.HTTPRequests[j]
		if a.Method != b.Method {
			return a.Method < b.Method
		}
		if a.Route != b.Route {
			return a.Route < b.Route
		}
		return a.Status < b.Status
	})
	sort.Slice(snapshot.UpstreamRequests, func(i, j int) bool {
		a, b := snapshot.UpstreamRequests[i], snapshot.UpstreamRequests[j]
		if a.Exchange != b.Exchange {
			return a.Exchange < b.Exchange
		}
		return a.Endpoint < b.Endpoint
	})
	return snapshot
}

func (c *Collector) PrometheusHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		s := c.Snapshot()
		var out strings.Builder
		const httpName = "tickrelay_http_requests_total"
		family(&out, httpName, "counter", "HTTP requests handled by the gateway.")
		for _, row := range s.HTTPRequests {
			fmt.Fprintf(&out, "%s{method=%s,route=%s,status=%q} %d\n", httpName,
				label(row.Method), label(row.Route), strconv.Itoa(row.Status), row.Count)
		}
		for _, metric := range []struct {
			name, help string
			value      func(UpstreamStats) string
		}{
			{"tickrelay_upstream_requests_total", "Upstream HTTP attempts.", func(row UpstreamStats) string {
				return strconv.FormatUint(row.Count, 10)
			}},
			{"tickrelay_upstream_errors_total", "Failed upstream HTTP attempts.", func(row UpstreamStats) string {
				return strconv.FormatUint(row.Errors, 10)
			}},
			{"tickrelay_upstream_latency_milliseconds_total", "Cumulative upstream HTTP latency in milliseconds.", func(row UpstreamStats) string {
				return strconv.FormatFloat(row.TotalLatencyMs, 'f', -1, 64)
			}},
		} {
			family(&out, metric.name, "counter", metric.help)
			for _, row := range s.UpstreamRequests {
				fmt.Fprintf(&out, "%s{exchange=%s,endpoint=%s} %s\n", metric.name,
					label(string(row.Exchange)), label(row.Endpoint), metric.value(row))
			}
		}
		const cacheName = "tickrelay_cache_lookups_total"
		family(&out, cacheName, "counter", "Market data cache lookups.")
		fmt.Fprintf(&out, "%s{result=\"hit\"} %d\n%s{result=\"miss\"} %d\n", cacheName, s.CacheHits, cacheName, s.CacheMisses)
		family(&out, "tickrelay_ws_downstream_clients", "gauge", "Active downstream WebSocket clients.")
		fmt.Fprintf(&out, "tickrelay_ws_downstream_clients %d\n", s.WSDownstreamClients)
		family(&out, "tickrelay_ws_upstream_subscriptions", "gauge", "Active upstream WebSocket subscriptions.")
		fmt.Fprintf(&out, "tickrelay_ws_upstream_subscriptions %d\n", s.WSUpstreamSubscriptions)
		family(&out, "tickrelay_proxy_requests_total", "counter", "Transparent proxy requests.")
		fmt.Fprintf(&out, "tickrelay_proxy_requests_total %d\n", s.ProxyRequests)
		const pushName = "tickrelay_push_deliveries_total"
		family(&out, pushName, "counter", "Push delivery outcomes.")
		fmt.Fprintf(&out, "%s{result=\"sent\"} %d\n%s{result=\"failed\"} %d\n%s{result=\"dropped\"} %d\n%s{result=\"retried\"} %d\n",
			pushName, s.Push.Sent, pushName, s.Push.Failed, pushName, s.Push.Dropped, pushName, s.Push.Retried)
		_, _ = io.WriteString(w, out.String())
	})
}

func family(w io.Writer, name, kind, help string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

var labelEscaper = strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"")

func label(value string) string {
	return "\"" + labelEscaper.Replace(value) + "\""
}
