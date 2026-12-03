package client

import (
	"bytes"
	"compress/gzip"
	"crypto/hmac"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var invalidWebhook = errors.New("invalid webhook signature")

// VerifyWebhookRequest authenticates the wire body before decoding gzip.
// The request body is consumed. Use WebhookMiddleware for replay protection.
func VerifyWebhookRequest(secret string, maxSkew time.Duration, r *http.Request) ([]byte, error) {
	wire, err := verifyWebhook(secret, maxSkew, r)
	if err != nil {
		return nil, err
	}
	return decodeWebhook(r.Header.Get("Content-Encoding"), wire)
}

func verifyWebhook(secret string, maxSkew time.Duration, r *http.Request) ([]byte, error) {
	ts, nonce, sig := r.Header.Get(headerTimestamp), r.Header.Get(headerNonce), r.Header.Get(headerSignature)
	unix, err := strconv.ParseInt(ts, 10, 64)
	signedAt, now := time.Unix(unix, 0), time.Now()
	if secret == "" || maxSkew <= 0 || err != nil || strings.TrimSpace(nonce) == "" || len(nonce) > 256 ||
		signedAt.Before(now.Truncate(time.Second).Add(-maxSkew)) || signedAt.After(now.Add(maxSkew)) {
		return nil, invalidWebhook
	}
	actual, err := hex.DecodeString(sig)
	if err != nil || len(actual) != 32 {
		return nil, invalidWebhook
	}
	var wire []byte
	if r.Body != nil {
		defer r.Body.Close()
		wire, err = io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
	}
	if !hmac.Equal(actual, signatureDigest(secret, r.Method, r.URL.EscapedPath(), r.URL.RawQuery, ts, nonce, wire)) ||
		time.Now().Truncate(time.Second).After(signedAt.Add(maxSkew)) {
		return nil, invalidWebhook
	}
	return wire, nil
}

func decodeWebhook(encoding string, data []byte) ([]byte, error) {
	switch {
	case encoding == "", strings.EqualFold(encoding, "identity"):
		return data, nil
	case strings.EqualFold(encoding, "gzip"):
		reader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		return io.ReadAll(reader)
	default:
		return nil, errors.New("unsupported webhook content encoding")
	}
}

// WebhookMiddleware authenticates each request once per nonce within the
// signature window and presents the decoded body to next.
func WebhookMiddleware(secret string, maxSkew time.Duration, next http.Handler) http.Handler {
	var mu sync.Mutex
	expires := make(map[string]time.Time)
	var nextSweep time.Time
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, err := verifyWebhook(secret, maxSkew, r)
		if err != nil {
			var limitErr *http.MaxBytesError
			if errors.As(err, &limitErr) {
				http.Error(w, "webhook body too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "invalid webhook", http.StatusUnauthorized)
			}
			return
		}
		nonce := r.Header.Get(headerNonce)
		unix, _ := strconv.ParseInt(r.Header.Get(headerTimestamp), 10, 64)
		expiry := time.Unix(unix, 0).Add(maxSkew).Add(time.Second)
		now := time.Now()
		mu.Lock()
		if !now.Before(nextSweep) {
			for key, expiration := range expires {
				if !now.Before(expiration) {
					delete(expires, key)
				}
			}
			nextSweep = now.Add(min(maxSkew, time.Minute))
		}
		if !now.Before(expiry) || now.Before(expires[nonce]) {
			mu.Unlock()
			http.Error(w, "invalid webhook nonce", http.StatusUnauthorized)
			return
		}
		expires[nonce] = expiry
		mu.Unlock()

		body, err := decodeWebhook(r.Header.Get("Content-Encoding"), wire)
		if err != nil {
			http.Error(w, "invalid webhook body", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.GetBody = nil
		r.ContentLength = int64(len(body))
		r.Header.Del("Content-Encoding")
		r.Header.Set("Content-Length", strconv.Itoa(len(body)))
		next.ServeHTTP(w, r)
	})
}
