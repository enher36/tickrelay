// Package security handles gateway request authentication and signing.
package security

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/enher36/tickrelay/internal/config"
)

const (
	HeaderAPIKey    = "X-API-Key"
	HeaderTimestamp = "X-Timestamp"
	HeaderNonce     = "X-Nonce"
	HeaderSignature = "X-Signature"
)

// ComputeSignature signs the uppercase method, escaped path, and exact raw query.
func ComputeSignature(secret, method, path, rawQuery, timestamp, nonce string, body []byte) string {
	return hex.EncodeToString(signatureDigest(secret, method, path, rawQuery, timestamp, nonce, body))
}

func signatureDigest(secret, method, path, rawQuery, timestamp, nonce string, body []byte) []byte {
	digest := sha256.Sum256(body)
	canonical := strings.Join([]string{
		strings.ToUpper(method), path, rawQuery, timestamp, nonce, hex.EncodeToString(digest[:]),
	}, "\n")
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(mac, canonical)
	return mac.Sum(nil)
}

func VerifySignature(secret, method, path, rawQuery, timestamp, nonce string, body []byte, signature string) bool {
	if len(signature) != 2*sha256.Size {
		return false
	}
	got, err := hex.DecodeString(signature)
	if err != nil {
		return false
	}
	return hmac.Equal(got, signatureDigest(secret, method, path, rawQuery, timestamp, nonce, body))
}

// CanonicalWSQuery removes the sig parameter for query-authenticated WebSocket
// requests, keeping the original encoding and order of all other parameters.
func CanonicalWSQuery(rawQuery string) string {
	parts := strings.Split(rawQuery, "&")
	keep := parts[:0]
	for _, part := range parts {
		key, _, _ := strings.Cut(part, "=")
		if name, err := url.QueryUnescape(key); err == nil && name == "sig" {
			continue
		}
		keep = append(keep, part)
	}
	return strings.Join(keep, "&")
}

type NonceCache struct {
	mu        sync.Mutex
	expires   map[string]time.Time
	ttl       time.Duration
	nextSweep time.Time
}

func NewNonceCache(ttl time.Duration) *NonceCache {
	if ttl <= 0 {
		ttl = time.Minute
	}
	return &NonceCache{expires: make(map[string]time.Time), ttl: ttl}
}

// Use atomically records a nonce and reports whether it was fresh.
func (c *NonceCache) Use(nonce string) bool {
	return c.use(nonce, time.Now(), time.Time{})
}

func (c *NonceCache) use(nonce string, now, validUntil time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !now.Before(c.nextSweep) {
		for key, expiry := range c.expires {
			if !now.Before(expiry) {
				delete(c.expires, key)
			}
		}
		c.nextSweep = now.Add(min(c.ttl, time.Minute))
	}
	if expiry := c.expires[nonce]; now.Before(expiry) {
		return false
	}
	expiry := now.Add(c.ttl)
	if validUntil.After(expiry) {
		expiry = validUntil
	}
	c.expires[nonce] = expiry
	return true
}

type IPAllowlist struct {
	prefixes []netip.Prefix
}

func NewIPAllowlist(entries []string) (IPAllowlist, error) {
	list := IPAllowlist{prefixes: make([]netip.Prefix, 0, len(entries))}
	for _, entry := range entries {
		value := strings.TrimSpace(entry)
		if ip, err := netip.ParseAddr(value); err == nil && ip.Zone() == "" {
			ip = ip.Unmap()
			list.prefixes = append(list.prefixes, netip.PrefixFrom(ip, ip.BitLen()))
			continue
		}
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return IPAllowlist{}, fmt.Errorf("invalid IP address or CIDR %q", entry)
		}
		if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
		}
		list.prefixes = append(list.prefixes, prefix.Masked())
	}
	return list, nil
}

// Allows returns true for any address when the allowlist is empty.
func (l IPAllowlist) Allows(ip netip.Addr) bool {
	return len(l.prefixes) == 0 || l.matches(ip)
}

func (l IPAllowlist) matches(ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}
	ip = ip.WithZone("").Unmap()
	for _, prefix := range l.prefixes {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

type Authenticator struct {
	allowed, trusted IPAllowlist
	apiKeys          [][sha256.Size]byte
	secret           string
	requireHMAC      bool
	skew             time.Duration
	nonces           *NonceCache
	maxBodyBytes     int64
	now              func() time.Time
}

// NewAuthenticator builds authentication middleware. A zero body limit uses 1 MiB.
func NewAuthenticator(cfg config.SecurityConfig, maxBodyBytes int64) (*Authenticator, error) {
	allowed, err := NewIPAllowlist(cfg.AllowedIPs)
	if err != nil {
		return nil, err
	}
	trusted, err := NewIPAllowlist(cfg.TrustedProxies)
	if err != nil {
		return nil, err
	}
	if cfg.RequireHMAC && strings.TrimSpace(cfg.HMACSecret) == "" {
		return nil, errors.New("HMAC authentication requires a secret")
	}
	if maxBodyBytes <= 0 {
		maxBodyBytes = 1 << 20
	}
	skew := time.Duration(cfg.TimestampSkewSec) * time.Second
	if skew <= 0 {
		skew = 30 * time.Second
	}
	a := &Authenticator{
		allowed: allowed, trusted: trusted, secret: cfg.HMACSecret, requireHMAC: cfg.RequireHMAC,
		skew: skew, nonces: NewNonceCache(time.Duration(cfg.NonceTTLSec) * time.Second),
		maxBodyBytes: maxBodyBytes, now: time.Now,
	}
	for _, key := range cfg.APIKeys {
		if strings.TrimSpace(key) == "" {
			return nil, errors.New("API key cannot be blank")
		}
		a.apiKeys = append(a.apiKeys, sha256.Sum256([]byte(key)))
	}
	return a, nil
}

// Middleware enforces the allowlist, a configured API key, and required signatures.
// Only the probe routes are available when no API keys are configured.
func (a *Authenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			next.ServeHTTP(w, r)
			return
		}
		if !a.allowed.Allows(a.clientIP(r)) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		var query url.Values
		if isWebSocketUpgrade(r) {
			var err error
			query, err = url.ParseQuery(r.URL.RawQuery)
			if err != nil || len(query["api_key"]) > 1 || len(query["ts"]) > 1 || len(query["nonce"]) > 1 || len(query["sig"]) > 1 {
				http.Error(w, "invalid websocket query", http.StatusBadRequest)
				return
			}
		}
		key := r.Header.Get(HeaderAPIKey)
		if key == "" {
			key = query.Get("api_key")
		}
		if !a.validAPIKey(key) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if a.requireHMAC && !a.verify(w, r, query) {
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *Authenticator) validAPIKey(key string) bool {
	input := sha256.Sum256([]byte(key))
	valid := false
	for _, expected := range a.apiKeys {
		valid = hmac.Equal(input[:], expected[:]) || valid
	}
	return valid
}

func (a *Authenticator) verify(w http.ResponseWriter, r *http.Request, query url.Values) bool {
	ts, nonce, sig := r.Header.Get(HeaderTimestamp), r.Header.Get(HeaderNonce), r.Header.Get(HeaderSignature)
	rawQuery := r.URL.RawQuery
	if query != nil && ts == "" && nonce == "" && sig == "" {
		ts, nonce, sig = query.Get("ts"), query.Get("nonce"), query.Get("sig")
		rawQuery = CanonicalWSQuery(rawQuery)
	}
	unix, err := strconv.ParseInt(ts, 10, 64)
	signedAt := time.Unix(unix, 0)
	if err != nil || len(nonce) == 0 || len(nonce) > 256 || len(sig) != 2*sha256.Size ||
		!a.timestampAllowed(signedAt, a.now()) {
		http.Error(w, "invalid request signature", http.StatusUnauthorized)
		return false
	}
	var body []byte
	if r.Body != nil && r.Body != http.NoBody {
		reader := http.MaxBytesReader(w, r.Body, a.maxBodyBytes)
		body, err = io.ReadAll(reader)
		_ = reader.Close()
		if err != nil {
			var limitErr *http.MaxBytesError
			if errors.As(err, &limitErr) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "cannot read request body", http.StatusBadRequest)
			}
			return false
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	now := a.now()
	if !a.timestampAllowed(signedAt, now) ||
		!VerifySignature(a.secret, r.Method, r.URL.EscapedPath(), rawQuery, ts, nonce, body, sig) ||
		!a.nonces.use(nonce, now, signedAt.Add(a.skew).Add(time.Second)) {
		http.Error(w, "invalid request signature", http.StatusUnauthorized)
		return false
	}
	return true
}

func (a *Authenticator) timestampAllowed(signedAt, now time.Time) bool {
	// Compare whole Unix seconds, as the signed timestamp has one-second precision.
	return !signedAt.Before(now.Truncate(time.Second).Add(-a.skew)) && !signedAt.After(now.Add(a.skew))
}

func isWebSocketUpgrade(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	for _, value := range r.Header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

func (a *Authenticator) clientIP(r *http.Request) netip.Addr {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, _ := netip.ParseAddr(host)
	if !a.trusted.matches(peer) {
		return peer
	}
	forwarded := r.Header.Values("X-Forwarded-For")
	if len(forwarded) == 0 {
		return peer
	}
	chain := strings.Split(strings.Join(forwarded, ","), ",")
	for i := len(chain) - 1; i >= 0; i-- {
		hop, err := netip.ParseAddr(strings.TrimSpace(chain[i]))
		if err != nil || hop.Zone() != "" {
			return netip.Addr{}
		}
		peer = hop
		if !a.trusted.matches(peer) {
			break
		}
	}
	return peer
}
