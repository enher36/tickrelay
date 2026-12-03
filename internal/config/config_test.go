package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/model"
)

func writeConfig(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.ListenAddr != ":8080" || cfg.Security.TimestampSkewSec != 30 || cfg.Security.NonceTTLSec != 60 ||
		!cfg.Cache.Enabled || cfg.Cache.MaxEntries < 1 || len(cfg.Proxy.AllowedMethods) != 1 || cfg.Proxy.AllowedMethods[0] != "GET" {
		t.Fatalf("unexpected default config: %+v", cfg)
	}
	for _, name := range []model.Exchange{model.ExchangeOKX, model.ExchangeBinance, model.ExchangeBitget} {
		ex, ok := cfg.Exchanges.Get(name)
		if !ok || !ex.Enabled || ex.SpotBaseURL == "" || ex.FuturesWSURL == "" {
			t.Errorf("%s defaults = %+v", name, ex)
		}
	}
}

func TestLoadYAMLAndEnv(t *testing.T) {
	path := writeConfig(t, `
server:
  listen_addr: "127.0.0.1:9000"
  read_timeout: 3s
security:
  api_keys: [yaml-key]
  allowed_ips: [127.0.0.1, "2001:db8::/32"]
outbound:
  proxy_url: socks5://127.0.0.1:1080
exchanges:
  bitget:
    rate_limit_rps: 2.5
push:
  enabled: true
  jobs:
    - name: sample
      enabled: true
      mode: poll
      exchange: bitget
      market: spot
      channel: kline
      symbol: BTC-USDT
      interval: 1m
      sink_type: webhook
      target_url: https://relay.example/market
      hmac_secret: job-secret
      headers: {X-Job: candles}
`)
	t.Setenv("TICKRELAY_SERVER_LISTEN_ADDR", ":9090")
	t.Setenv("TICKRELAY_SERVER_TLS_ENABLED", "true")
	t.Setenv("TICKRELAY_SERVER_TLS_CERT_FILE", "cert.pem")
	t.Setenv("TICKRELAY_SERVER_TLS_KEY_FILE", "key.pem")
	t.Setenv("TICKRELAY_SECURITY_API_KEYS", "first, second")
	t.Setenv("TICKRELAY_SECURITY_REQUIRE_HMAC", "true")
	t.Setenv("TICKRELAY_SECURITY_HMAC_SECRET", "not-a-real-secret")
	t.Setenv("TICKRELAY_LOGGING_FORMAT", "text")
	t.Setenv("TICKRELAY_EXCHANGES_BINANCE_ENABLED", "false")
	t.Setenv("TICKRELAY_PROXY_MAX_BODY_BYTES", "10000000")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.ListenAddr != ":9090" || cfg.Server.ReadTimeout != 3*time.Second ||
		cfg.Server.WriteTimeout != Default().Server.WriteTimeout || !cfg.Server.TLS.Enabled ||
		len(cfg.Security.APIKeys) != 2 || cfg.Security.APIKeys[1] != "second" || len(cfg.Security.AllowedIPs) != 2 ||
		cfg.Exchanges.Binance.Enabled || cfg.Exchanges.Bitget.RateLimitRPS != 2.5 || cfg.Logging.Format != "text" ||
		cfg.Proxy.MaxBodyBytes != 10000000 || cfg.Outbound.ProxyURL != "socks5://127.0.0.1:1080" {
		t.Fatalf("YAML/env behavior mismatch: %+v", cfg)
	}
	if job := cfg.Push.Jobs[0]; job.BatchSize != 1 || job.PollIntervalMs <= 0 || job.Headers["X-Job"] != "candles" {
		t.Errorf("unexpected job: %+v", job)
	}
	t.Setenv("TICKRELAY_PUSH_JOBS", `[{name: disabled-override, enabled: false}]`)
	cfg, err = Load(path)
	if err != nil || len(cfg.Push.Jobs) != 1 || cfg.Push.Jobs[0].Name != "disabled-override" {
		t.Fatalf("job list override = %+v, %v", cfg, err)
	}
}

func TestValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"address", func(c *Config) { c.Server.ListenAddr = "8080" }, "listen_addr"},
		{"TLS", func(c *Config) { c.Server.TLS.Enabled = true }, "cert_file"},
		{"HMAC", func(c *Config) { c.Security.RequireHMAC = true }, "hmac_secret"},
		{"allowlist", func(c *Config) { c.Security.AllowedIPs = []string{"10.0.0.0/99"} }, "CIDR"},
		{"proxy URL", func(c *Config) { c.Outbound.ProxyURL = "ftp://local" }, "proxy_url"},
		{"cache", func(c *Config) { c.Cache.TickerTTLMs = -1 }, "TTL"},
		{"rate", func(c *Config) { c.Exchanges.OKX.RateLimitBurst = 0 }, "rate and burst"},
		{"method", func(c *Config) { c.Proxy.Enabled = true; c.Proxy.AllowedMethods = []string{"CONNECT"} }, "CONNECT"},
		{"logging", func(c *Config) { c.Logging.Format = "xml" }, "logging.format"},
		{"job", func(c *Config) {
			c.Push = PushConfig{Enabled: true, Jobs: []PushJobConfig{{
				Name: "bad", Enabled: true, Exchange: model.ExchangeOKX, Market: model.MarketSpot, Symbol: "BTC-USDT", Mode: "ws",
				Channel: model.ChannelFundingRate,
			}}}
		}, "funding_rate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			tc.edit(&cfg)
			if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v; want error containing %q", err, tc.want)
			}
		})
	}
}

func TestLoadRejectsInvalidInput(t *testing.T) {
	for _, text := range []string{"server: {typo: true}", "outbound: []", "--- {}\n--- {}"} {
		if _, err := Load(writeConfig(t, text)); err == nil {
			t.Errorf("accepted %q", text)
		}
	}
	t.Setenv("TICKRELAY_SERVER_READ_TIMEOUT", "three")
	if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "TICKRELAY_SERVER_READ_TIMEOUT") {
		t.Fatalf("invalid duration override returned %v", err)
	}
}
