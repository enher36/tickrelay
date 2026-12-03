package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNormalizeSymbol(t *testing.T) {
	for input, want := range map[string]string{
		" btc/usdt ": "BTC-USDT", "bTc_usdt": "BTC-USDT", "BTCUSDT": "BTC-USDT",
		"1000pepe-usdt": "1000PEPE-USDT", "ETHFDUSD": "ETH-FDUSD", "abc-xyz": "ABC-XYZ",
	} {
		base, quote, canonical, err := NormalizeSymbol(input)
		if err != nil || canonical != want || base+"-"+quote != want {
			t.Errorf("NormalizeSymbol(%q) = %q %q %q, %v; want %s", input, base, quote, canonical, err, want)
		}
	}
	for _, input := range []string{"", "BTC-", "-USDT", "BTC-USDT-SWAP", "BTC / USD", "BT☃-USDT", "BTCUNK"} {
		if _, _, _, err := NormalizeSymbol(input); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}

func TestSymbolRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		ex     Exchange
		market MarketType
		want   string
	}{
		{ExchangeOKX, MarketSpot, "BTC-USDT"},
		{ExchangeOKX, MarketPerp, "BTC-USDT-SWAP"},
		{ExchangeBinance, MarketSpot, "BTCUSDT"},
		{ExchangeBinance, MarketPerp, "BTCUSDT"},
		{ExchangeBitget, MarketSpot, "BTCUSDT"},
		{ExchangeBitget, MarketPerp, "BTCUSDT"},
	} {
		t.Run(string(tc.ex)+"/"+string(tc.market), func(t *testing.T) {
			got, err := ToExchangeSymbol(tc.ex, tc.market, "btc/usdt")
			if err != nil || got != tc.want || FromExchangeSymbol(tc.ex, tc.market, strings.ToLower(got)) != "BTC-USDT" {
				t.Fatalf("round trip returned %q, %v", got, err)
			}
		})
	}
	if _, err := ToExchangeSymbol("unknown", MarketSpot, "BTC-USDT"); err == nil {
		t.Error("unknown exchange accepted")
	}
	if _, err := ToExchangeSymbol(ExchangeOKX, "unknown", "BTC-USDT"); err == nil {
		t.Error("unknown market accepted")
	}
	if FromExchangeSymbol(ExchangeOKX, MarketPerp, "BTC-USDT-FUTURE") != "" {
		t.Error("unsupported OKX instrument accepted")
	}
}

func TestNormalizeInterval(t *testing.T) {
	canonical := []string{"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d", "1w"}
	upper := []string{"1m", "3m", "5m", "15m", "30m", "1H", "2H", "4H", "6H", "12H", "1D", "1W"}
	spot := []string{"1min", "3min", "5min", "15min", "30min", "1h", "", "4h", "6h", "12h", "1day", "1week"}
	for _, market := range []MarketType{MarketSpot, MarketPerp} {
		for _, tc := range []struct {
			ex        Exchange
			intervals []string
		}{{ExchangeOKX, upper}, {ExchangeBinance, canonical}, {ExchangeBitget, upper}} {
			expected := tc.intervals
			if tc.ex == ExchangeBitget && market == MarketSpot {
				expected = spot
			}
			for i, interval := range canonical {
				got, err := NormalizeInterval(tc.ex, market, interval)
				if got != expected[i] || (err != nil) != (expected[i] == "") {
					t.Errorf("%s/%s/%s = %q, %v; want %q", tc.ex, market, interval, got, err, expected[i])
				}
			}
		}
	}
	if _, err := NormalizeInterval(ExchangeOKX, MarketSpot, "1M"); err == nil {
		t.Error("noncanonical interval accepted")
	}
	if IntervalDuration("1w") != 7*24*time.Hour || IntervalDuration("bad") != 0 {
		t.Error("wrong canonical duration")
	}
}

func TestResponseJSON(t *testing.T) {
	response := APIResponse[Ticker]{
		Data: Ticker{Exchange: ExchangeOKX, Market: MarketSpot, Symbol: "BTC-USDT", BidSize: 2.5},
		Meta: APIMeta{RequestID: "abc", ServerTime: 1700000000000},
	}
	raw, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"bid_size":2.5`, `"request_id":"abc"`, `"server_time":1700000000000`} {
		if !strings.Contains(string(raw), field) {
			t.Errorf("missing %s in %s", field, raw)
		}
	}
	var decoded APIResponse[Ticker]
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded != response {
		t.Fatalf("round trip = %+v, %v", decoded, err)
	}
}
