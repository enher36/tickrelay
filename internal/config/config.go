// Package config loads and validates the gateway's runtime configuration.
package config

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/enher36/tickrelay/internal/model"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Security  SecurityConfig  `yaml:"security"`
	Outbound  OutboundConfig  `yaml:"outbound"`
	Cache     CacheConfig     `yaml:"cache"`
	Exchanges ExchangesConfig `yaml:"exchanges"`
	Proxy     ProxyConfig     `yaml:"proxy"`
	Push      PushConfig      `yaml:"push"`
	Logging   LoggingConfig   `yaml:"logging"`
}

type ServerConfig struct {
	ListenAddr      string        `yaml:"listen_addr"`
	ReadTimeout     time.Duration `yaml:"read_timeout"`
	WriteTimeout    time.Duration `yaml:"write_timeout"`
	IdleTimeout     time.Duration `yaml:"idle_timeout"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	TLS             TLSConfig     `yaml:"tls"`
}

type TLSConfig struct {
	Enabled  bool   `yaml:"enabled"`
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

type SecurityConfig struct {
	APIKeys          []string `yaml:"api_keys"`
	HMACSecret       string   `yaml:"hmac_secret"`
	RequireHMAC      bool     `yaml:"require_hmac"`
	TimestampSkewSec int      `yaml:"timestamp_skew_sec"`
	NonceTTLSec      int      `yaml:"nonce_ttl_sec"`
	AllowedIPs       []string `yaml:"allowed_ips"`
	TrustedProxies   []string `yaml:"trusted_proxies"`
}

type OutboundConfig struct {
	ProxyURL           string `yaml:"proxy_url"`
	TimeoutSec         int    `yaml:"timeout_sec"`
	MaxIdleConns       int    `yaml:"max_idle_conns"`
	MaxRetries         int    `yaml:"max_retries"`
	RetryBaseBackoffMs int    `yaml:"retry_base_backoff_ms"`
}

type CacheConfig struct {
	Enabled          bool `yaml:"enabled"`
	TickerTTLMs      int  `yaml:"ticker_ttl_ms"`
	OrderBookTTLMs   int  `yaml:"order_book_ttl_ms"`
	KlineTTLMs       int  `yaml:"kline_ttl_ms"`
	FundingRateTTLMs int  `yaml:"funding_rate_ttl_ms"`
	MaxEntries       int  `yaml:"max_entries"`
}

type ExchangesConfig struct {
	OKX     ExchangeConfig `yaml:"okx"`
	Binance ExchangeConfig `yaml:"binance"`
	Bitget  ExchangeConfig `yaml:"bitget"`
}

type ExchangeConfig struct {
	Enabled        bool    `yaml:"enabled"`
	SpotBaseURL    string  `yaml:"spot_base_url"`
	FuturesBaseURL string  `yaml:"futures_base_url"`
	SpotWSURL      string  `yaml:"spot_ws_url"`
	FuturesWSURL   string  `yaml:"futures_ws_url"`
	RateLimitRPS   float64 `yaml:"rate_limit_rps"`
	RateLimitBurst int     `yaml:"rate_limit_burst"`
}

type ProxyConfig struct {
	Enabled             bool     `yaml:"enabled"`
	AllowedMethods      []string `yaml:"allowed_methods"`
	AllowPrivateHeaders bool     `yaml:"allow_private_headers"`
	MaxBodyBytes        int64    `yaml:"max_body_bytes"`
	TimeoutSec          int      `yaml:"timeout_sec"`
}

type PushConfig struct {
	Enabled bool            `yaml:"enabled"`
	Jobs    []PushJobConfig `yaml:"jobs"`
}

type PushJobConfig struct {
	Name            string            `yaml:"name"`
	Enabled         bool              `yaml:"enabled"`
	Mode            string            `yaml:"mode"`
	PollIntervalMs  int               `yaml:"poll_interval_ms"`
	Exchange        model.Exchange    `yaml:"exchange"`
	Market          model.MarketType  `yaml:"market"`
	Channel         model.Channel     `yaml:"channel"`
	Symbol          string            `yaml:"symbol"`
	Interval        string            `yaml:"interval"`
	Depth           int               `yaml:"depth"`
	SinkType        string            `yaml:"sink_type"`
	TargetURL       string            `yaml:"target_url"`
	HMACSecret      string            `yaml:"hmac_secret"`
	Headers         map[string]string `yaml:"headers"`
	BatchSize       int               `yaml:"batch_size"`
	FlushIntervalMs int               `yaml:"flush_interval_ms"`
	Gzip            bool              `yaml:"gzip"`
	MaxRetries      int               `yaml:"max_retries"`
	QueueSize       int               `yaml:"queue_size"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

func Default() Config {
	return Config{
		Server: ServerConfig{
			ListenAddr: ":8080", ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second,
			IdleTimeout: 60 * time.Second, ShutdownTimeout: 10 * time.Second,
		},
		Security: SecurityConfig{TimestampSkewSec: 30, NonceTTLSec: 60},
		Outbound: OutboundConfig{TimeoutSec: 10, MaxIdleConns: 100, MaxRetries: 2, RetryBaseBackoffMs: 250},
		Cache: CacheConfig{
			Enabled: true, TickerTTLMs: 500, OrderBookTTLMs: 250, KlineTTLMs: 1500,
			FundingRateTTLMs: 3000, MaxEntries: 10000,
		},
		Exchanges: ExchangesConfig{
			OKX: ExchangeConfig{
				Enabled: true, SpotBaseURL: "https://www.okx.com", FuturesBaseURL: "https://www.okx.com",
				SpotWSURL: "wss://ws.okx.com/ws/v5/public", FuturesWSURL: "wss://ws.okx.com/ws/v5/public",
				RateLimitRPS: 8, RateLimitBurst: 8,
			},
			Binance: ExchangeConfig{
				Enabled: true, SpotBaseURL: "https://api.binance.com", FuturesBaseURL: "https://fapi.binance.com",
				SpotWSURL: "wss://stream.binance.com:9443/ws", FuturesWSURL: "wss://fstream.binance.com/market/ws",
				RateLimitRPS: 8, RateLimitBurst: 8,
			},
			Bitget: ExchangeConfig{
				Enabled: true, SpotBaseURL: "https://api.bitget.com", FuturesBaseURL: "https://api.bitget.com",
				SpotWSURL: "wss://ws.bitget.com/v2/ws/public", FuturesWSURL: "wss://ws.bitget.com/v2/ws/public",
				RateLimitRPS: 8, RateLimitBurst: 8,
			},
		},
		Proxy:   ProxyConfig{AllowedMethods: []string{http.MethodGet}, MaxBodyBytes: 1 << 20, TimeoutSec: 15},
		Logging: LoggingConfig{Level: "info", Format: "json"},
	}
}

// Load applies defaults, optional YAML, then TICKRELAY_* overrides and validates the result.
// Environment variable names follow YAML keys, for example TICKRELAY_SERVER_TLS_ENABLED.
// String lists accept comma-separated values. TICKRELAY_PUSH_JOBS accepts a YAML list.
func Load(path string) (*Config, error) {
	cfg := Default()
	if path != "" {
		file, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open config: %w", err)
		}
		defer file.Close()
		if err := decodeYAML(file, &cfg); err != nil {
			return nil, fmt.Errorf("decode config: %w", err)
		}
	}
	if err := applyEnv(reflect.ValueOf(&cfg).Elem(), "TICKRELAY"); err != nil {
		return nil, err
	}
	for i := range cfg.Push.Jobs {
		job := &cfg.Push.Jobs[i]
		if job.PollIntervalMs == 0 {
			job.PollIntervalMs = 1000
		}
		if job.BatchSize == 0 {
			job.BatchSize = 1
		}
		if job.FlushIntervalMs == 0 {
			job.FlushIntervalMs = 1000
		}
		if job.QueueSize == 0 {
			job.QueueSize = 256
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func decodeYAML(r io.Reader, dest any) error {
	decoder := yaml.NewDecoder(r)
	decoder.KnownFields(true)
	if err := decoder.Decode(dest); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return errors.New("expected a single YAML document")
	}
	return nil
}

func applyEnv(value reflect.Value, prefix string) error {
	for i := 0; i < value.NumField(); i++ {
		field := value.Field(i)
		key := prefix + "_" + strings.ToUpper(value.Type().Field(i).Tag.Get("yaml"))
		if field.Kind() == reflect.Struct {
			if err := applyEnv(field, key); err != nil {
				return err
			}
		} else if raw, exists := os.LookupEnv(key); exists {
			if err := setEnv(field, raw); err != nil {
				return fmt.Errorf("invalid value for %s", key)
			}
		}
	}
	return nil
}

func setEnv(field reflect.Value, raw string) error {
	if field.Type() == reflect.TypeOf(time.Duration(0)) {
		duration, err := time.ParseDuration(raw)
		if err == nil {
			field.SetInt(int64(duration))
		}
		return err
	}
	switch field.Kind() {
	case reflect.String:
		field.SetString(raw)
	case reflect.Bool:
		n, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		field.SetBool(n)
	case reflect.Int, reflect.Int64:
		n, err := strconv.ParseInt(raw, 10, field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetInt(n)
	case reflect.Float64:
		n, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return err
		}
		field.SetFloat(n)
	case reflect.Slice:
		field.Set(reflect.Zero(field.Type()))
		if strings.TrimSpace(raw) == "" {
			return nil
		}
		if field.Type().Elem().Kind() == reflect.String && !strings.HasPrefix(strings.TrimSpace(raw), "[") {
			values := strings.Split(raw, ",")
			for i := range values {
				values[i] = strings.TrimSpace(values[i])
			}
			field.Set(reflect.ValueOf(values))
			return nil
		}
		return decodeYAML(strings.NewReader(raw), field.Addr().Interface())
	default:
		return errors.New("unsupported environment override type")
	}
	return nil
}

func (cfg Config) Validate() error {
	_, port, err := net.SplitHostPort(cfg.Server.ListenAddr)
	portNumber, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || portNumber == 0 {
		return errors.New("server.listen_addr must be host:port with a port in 1–65535")
	}
	s := cfg.Server
	if s.ReadTimeout <= 0 || s.WriteTimeout <= 0 || s.IdleTimeout <= 0 || s.ShutdownTimeout <= 0 {
		return errors.New("server timeouts must be positive")
	}
	if s.TLS.Enabled && (strings.TrimSpace(s.TLS.CertFile) == "" || strings.TrimSpace(s.TLS.KeyFile) == "") {
		return errors.New("server TLS requires cert_file and key_file")
	}
	security := cfg.Security
	if security.RequireHMAC && strings.TrimSpace(security.HMACSecret) == "" {
		return errors.New("security.hmac_secret is required when require_hmac is enabled")
	}
	if !validDuration(security.TimestampSkewSec, time.Second) || !validDuration(security.NonceTTLSec, time.Second) {
		return errors.New("security timestamp skew and nonce TTL must be positive durations")
	}
	for _, key := range security.APIKeys {
		if strings.TrimSpace(key) == "" {
			return errors.New("security.api_keys contains a blank key")
		}
	}
	for _, entries := range [][]string{security.AllowedIPs, security.TrustedProxies} {
		for _, entry := range entries {
			addr, addrErr := netip.ParseAddr(strings.TrimSpace(entry))
			_, prefixErr := netip.ParsePrefix(strings.TrimSpace(entry))
			if (addrErr != nil || addr.Zone() != "") && prefixErr != nil {
				return fmt.Errorf("invalid security IP address or CIDR %q", entry)
			}
		}
	}
	o := cfg.Outbound
	if !validDuration(o.TimeoutSec, time.Second) || o.MaxIdleConns <= 0 || o.MaxRetries < 0 ||
		!validDuration(o.RetryBaseBackoffMs, time.Millisecond) {
		return errors.New("invalid outbound timeout, connection pool, or retry settings")
	}
	if o.ProxyURL != "" && !validURL(o.ProxyURL, "http", "https", "socks5", "socks5h") {
		return errors.New("outbound.proxy_url must be an HTTP, HTTPS, or SOCKS5 URL")
	}
	c := cfg.Cache
	if c.Enabled && (c.MaxEntries <= 0 || !validDuration(c.TickerTTLMs, time.Millisecond) ||
		!validDuration(c.OrderBookTTLMs, time.Millisecond) || !validDuration(c.KlineTTLMs, time.Millisecond) ||
		!validDuration(c.FundingRateTTLMs, time.Millisecond)) {
		return errors.New("enabled cache requires positive TTLs and max_entries")
	}
	for _, ex := range []model.Exchange{model.ExchangeOKX, model.ExchangeBinance, model.ExchangeBitget} {
		e, _ := cfg.Exchanges.Get(ex)
		if !e.Enabled {
			continue
		}
		if !validURL(e.SpotBaseURL, "http", "https") || !validURL(e.FuturesBaseURL, "http", "https") ||
			!validURL(e.SpotWSURL, "ws", "wss") || !validURL(e.FuturesWSURL, "ws", "wss") {
			return fmt.Errorf("exchanges.%s has an invalid REST or websocket URL", ex)
		}
		if e.RateLimitRPS <= 0 || math.IsNaN(e.RateLimitRPS) || math.IsInf(e.RateLimitRPS, 0) || e.RateLimitBurst <= 0 {
			return fmt.Errorf("exchanges.%s requires a finite positive rate and burst", ex)
		}
	}
	if cfg.Proxy.Enabled {
		if len(cfg.Proxy.AllowedMethods) == 0 || cfg.Proxy.MaxBodyBytes <= 0 || !validDuration(cfg.Proxy.TimeoutSec, time.Second) {
			return errors.New("enabled proxy requires allowed methods, max_body_bytes and timeout_sec")
		}
		for _, method := range cfg.Proxy.AllowedMethods {
			switch method {
			case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
				http.MethodDelete, http.MethodOptions:
			default:
				return fmt.Errorf("unsupported proxy method %q", method)
			}
		}
	}
	switch cfg.Logging.Level {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("logging.level must be debug, info, warn or error")
	}
	if cfg.Logging.Format != "json" && cfg.Logging.Format != "text" {
		return errors.New("logging.format must be json or text")
	}
	if cfg.Push.Enabled {
		names := make(map[string]bool, len(cfg.Push.Jobs))
		for i, job := range cfg.Push.Jobs {
			if !job.Enabled {
				continue
			}
			if strings.TrimSpace(job.Name) == "" || names[job.Name] {
				return fmt.Errorf("push job %d must have a unique nonblank name", i)
			}
			names[job.Name] = true
			if err := cfg.validateJob(job); err != nil {
				return fmt.Errorf("push job %q: %w", job.Name, err)
			}
		}
	}
	return nil
}

func (e ExchangesConfig) Get(ex model.Exchange) (ExchangeConfig, bool) {
	switch ex {
	case model.ExchangeOKX:
		return e.OKX, true
	case model.ExchangeBinance:
		return e.Binance, true
	case model.ExchangeBitget:
		return e.Bitget, true
	default:
		return ExchangeConfig{}, false
	}
}

func (cfg Config) validateJob(job PushJobConfig) error {
	ex, _ := cfg.Exchanges.Get(job.Exchange)
	if !ex.Enabled {
		return errors.New("exchange must be enabled")
	}
	if _, err := model.ToExchangeSymbol(job.Exchange, job.Market, job.Symbol); err != nil {
		return err
	}
	switch job.Mode {
	case "ws":
	case "poll":
		if !validDuration(job.PollIntervalMs, time.Millisecond) {
			return errors.New("poll_interval_ms must be a positive duration")
		}
	default:
		return errors.New("mode must be ws or poll")
	}
	switch job.Channel {
	case model.ChannelTicker, model.ChannelOrderBook:
	case model.ChannelKline:
		if _, err := model.NormalizeInterval(job.Exchange, job.Market, job.Interval); err != nil {
			return err
		}
	case model.ChannelFundingRate:
		if job.Market != model.MarketPerp {
			return errors.New("funding_rate requires the perp market")
		}
	default:
		return errors.New("unsupported channel")
	}
	switch job.SinkType {
	case "webhook":
		if !validURL(job.TargetURL, "http", "https") {
			return errors.New("webhook requires an HTTP(S) target_url")
		}
	case "reverse_ws":
		if !validURL(job.TargetURL, "ws", "wss") {
			return errors.New("reverse_ws requires a WS(S) target_url")
		}
	default:
		return errors.New("sink_type must be webhook or reverse_ws")
	}
	if job.BatchSize <= 0 || job.QueueSize <= 0 || job.MaxRetries < 0 || job.Depth < 0 ||
		!validDuration(job.FlushIntervalMs, time.Millisecond) {
		return errors.New("invalid batch, flush, queue, retry, or depth settings")
	}
	return nil
}

func validDuration(value int, unit time.Duration) bool {
	return value > 0 && int64(value) <= math.MaxInt64/int64(unit)
}

func validURL(raw string, schemes ...string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.Fragment != "" {
		return false
	}
	for _, scheme := range schemes {
		if u.Scheme == scheme {
			return true
		}
	}
	return false
}
