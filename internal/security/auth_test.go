package security

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/config"
)

func TestSignatureVector(t *testing.T) {
	const signature = "ae4e28ac851b206f78b31aba20fce6e1bf6887e6f46ece252c021865a029e971"
	body := []byte("hello")
	if got := ComputeSignature("secret", "POST", "/v1/a%2Fb", "b=2&a=%2B", "1700000000", "nonce-1", body); got != signature {
		t.Fatalf("signature = %s, want %s", got, signature)
	}
	if !VerifySignature("secret", "POST", "/v1/a%2Fb", "b=2&a=%2B", "1700000000", "nonce-1", body, signature) ||
		VerifySignature("secret", "POST", "/v1/a%2Fb", "a=%2B&b=2", "1700000000", "nonce-1", body, signature) ||
		VerifySignature("secret", "POST", "/v1/a%2Fb", "b=2&a=%2B", "1700000000", "nonce-1", body, strings.Repeat("z", 64)) {
		t.Fatal("unexpected verification result")
	}
}

func buildAuth(t *testing.T, cfg config.SecurityConfig, bytes int64) *Authenticator {
	t.Helper()
	auth, err := NewAuthenticator(cfg, bytes)
	if err != nil {
		t.Fatal(err)
	}
	return auth
}

func status(handler http.Handler, request *http.Request) int {
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, request)
	return w.Code
}

var success = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
})

func TestAPIKeyAndHealth(t *testing.T) {
	unconfigured := buildAuth(t, config.SecurityConfig{}, 0).Middleware(success)
	if got := status(unconfigured, httptest.NewRequest("GET", "/v1/ticker", nil)); got != 401 {
		t.Fatalf("unconfigured API keys returned HTTP %d", got)
	}
	auth := buildAuth(t, config.SecurityConfig{APIKeys: []string{"first", "second"}}, 0)
	handler := auth.Middleware(success)
	for _, tc := range []struct {
		key  string
		code int
	}{
		{"first", 204}, {"second", 204}, {"invalid", 401}, {"", 401},
	} {
		r := httptest.NewRequest("GET", "/v1/ticker?api_key=first", nil)
		r.Header.Set(HeaderAPIKey, tc.key)
		if got := status(handler, r); got != tc.code {
			t.Errorf("key %q returned %d, want %d", tc.key, got, tc.code)
		}
	}
	auth = buildAuth(t, config.SecurityConfig{
		APIKeys: []string{"key"}, RequireHMAC: true, HMACSecret: "secret", AllowedIPs: []string{"203.0.113.2"},
	}, 0)
	for _, route := range []string{"/healthz", "/readyz"} {
		if got := status(auth.Middleware(success), httptest.NewRequest("GET", route, nil)); got != 204 {
			t.Errorf("%s returned %d", route, got)
		}
	}
}

func TestHMACMiddleware(t *testing.T) {
	clock := time.Unix(1700000000, 0)
	auth := buildAuth(t, config.SecurityConfig{
		APIKeys: []string{"key"}, RequireHMAC: true, HMACSecret: "secret", TimestampSkewSec: 30, NonceTTLSec: 5,
	}, 16)
	auth.now = func() time.Time { return clock }
	handler := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "original" {
			t.Errorf("downstream body = %q, %v", body, err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	makeRequest := func(body string, stamp int64, nonce string) *http.Request {
		r := httptest.NewRequest("POST", "/v1/a%2Fb?z=2&x=%2B", strings.NewReader(body))
		ts := strconv.FormatInt(stamp, 10)
		r.Header.Set(HeaderAPIKey, "key")
		r.Header.Set(HeaderTimestamp, ts)
		r.Header.Set(HeaderNonce, nonce)
		r.Header.Set(HeaderSignature, ComputeSignature("secret", r.Method, r.URL.EscapedPath(), r.URL.RawQuery, ts, nonce, []byte("original")))
		return r
	}
	stamp := clock.Unix()
	for _, tc := range []struct {
		name, body, nonce string
		stamp             int64
		want              int
	}{
		{"tampered", "modified", "a", stamp, 401},
		{"valid", "original", "a", stamp, 204},
		{"replayed", "original", "a", stamp, 401},
		{"expired", "original", "b", stamp - 31, 401},
		{"future", "original", "c", stamp + 31, 401},
		{"boundary", "original", "d", stamp - 30, 204},
		{"too large", strings.Repeat("x", 17), "e", stamp, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status(handler, makeRequest(tc.body, tc.stamp, tc.nonce)); got != tc.want {
				t.Fatalf("HTTP %d, want %d", got, tc.want)
			}
		})
	}
	clock = clock.Add(6 * time.Second)
	if got := status(handler, makeRequest("original", stamp, "a")); got != 401 {
		t.Fatalf("nonce replay after configured TTL returned %d", got)
	}
	clock = clock.Add(30 * time.Second)
	if got := status(handler, makeRequest("original", clock.Unix(), "a")); got != 204 {
		t.Fatalf("fresh request with expired nonce returned %d", got)
	}
}

func TestWebSocketQueryAuthentication(t *testing.T) {
	auth := buildAuth(t, config.SecurityConfig{APIKeys: []string{"key"}, RequireHMAC: true, HMACSecret: "secret"}, 0)
	auth.now = func() time.Time { return time.Unix(1700000000, 0) }
	h := auth.Middleware(success)
	const query = "symbol=BTC%2DUSDT&api_key=key&ts=1700000000&nonce=n"
	sig := ComputeSignature("secret", "GET", "/stream", query, "1700000000", "n", nil)
	const end = "&api_key=key&ts=1700000000&nonce=n"
	raw := "symbol=BTC%2DUSDT&%73ig=" + sig + end
	if CanonicalWSQuery(raw) != query {
		t.Fatalf("canonical websocket query = %s", CanonicalWSQuery(raw))
	}
	if got := status(h, httptest.NewRequest("GET", "/stream?"+raw, nil)); got != 401 {
		t.Fatalf("ordinary request accepted query credentials (HTTP %d)", got)
	}
	for _, tc := range []struct {
		query string
		want  int
	}{
		{raw + "&nonce=duplicate", 400}, {strings.Replace(raw, "%2D", "-", 1), 401}, {raw, 204}, {raw, 401},
	} {
		r := httptest.NewRequest("GET", "/stream?"+tc.query, nil)
		r.Header.Set("Upgrade", "websocket")
		r.Header.Set("Connection", "keep-alive, Upgrade")
		if got := status(h, r); got != tc.want {
			t.Errorf("websocket returned %d, want %d", got, tc.want)
		}
	}
}

func TestAllowlistTrustedProxies(t *testing.T) {
	auth := buildAuth(t, config.SecurityConfig{
		APIKeys:        []string{"key"},
		AllowedIPs:     []string{"203.0.113.0/24", "2001:db8::3"},
		TrustedProxies: []string{"10.0.0.0/8"},
	}, 0)
	h := auth.Middleware(success)
	for _, tc := range []struct {
		remote, forwarded string
		want              int
	}{
		{"203.0.113.9:1234", "", 204},
		{"[2001:db8::3]:1234", "", 204},
		{"[::ffff:203.0.113.9]:1234", "", 204},
		{"198.51.100.4:1234", "203.0.113.9", 403},
		{"10.0.0.1:1234", "203.0.113.9, 10.0.0.3", 204},
		{"10.0.0.1:1234", "203.0.113.9, 198.51.100.3, 10.0.0.3", 403},
		{"10.0.0.1:1234", "invalid-ip", 403},
		{"10.0.0.1:1234", "", 403},
	} {
		r := httptest.NewRequest("GET", "/data", nil)
		r.Header.Set(HeaderAPIKey, "key")
		r.RemoteAddr = tc.remote
		if tc.forwarded != "" {
			r.Header.Set("X-Forwarded-For", tc.forwarded)
		}
		if got := status(h, r); got != tc.want {
			t.Errorf("remote %q with XFF %q returned %d, want %d", tc.remote, tc.forwarded, got, tc.want)
		}
	}
	allow, err := NewIPAllowlist([]string{"::/0"})
	if err != nil || allow.Allows(netip.MustParseAddr("192.0.2.1")) {
		t.Fatal("IPv6 prefix unexpectedly permits IPv4")
	}
	if _, err := NewIPAllowlist([]string{"127.0.0.1/99"}); err == nil {
		t.Fatal("invalid prefix accepted")
	}
}

func TestNonceCacheConcurrentAndExpiry(t *testing.T) {
	cache := NewNonceCache(time.Second)
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cache.Use("shared") {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := accepted.Load(); got != 1 {
		t.Fatalf("accepted %d concurrent replays", got)
	}
	now := time.Now()
	if !cache.use("short", now, time.Time{}) || cache.use("short", now, time.Time{}) ||
		!cache.use("short", now.Add(time.Second), time.Time{}) {
		t.Fatal("unexpected nonce lifecycle")
	}
}
