package model

import (
	"fmt"
	"strings"
	"time"
)

// Check longer quote currencies first for symbols without a delimiter.
var knownQuotes = []string{
	"FDUSD", "USDT", "USDC", "BUSD", "TUSD", "USDP", "USDS", "USDD", "DAI",
	"BTC", "ETH", "BNB", "EUR", "GBP", "AUD", "BRL", "TRY", "JPY", "IDR", "MXN", "USD", "SOL",
}

func NormalizeSymbol(raw string) (base, quote, canonical string, err error) {
	symbol := strings.ToUpper(strings.TrimSpace(raw))
	symbol = strings.NewReplacer("/", "-", "_", "-").Replace(symbol)
	if before, after, found := strings.Cut(symbol, "-"); found {
		base, quote = before, after
	} else {
		for _, candidate := range knownQuotes {
			if len(symbol) > len(candidate) && strings.HasSuffix(symbol, candidate) {
				base, quote = strings.TrimSuffix(symbol, candidate), candidate
				break
			}
		}
	}
	if !symbolPart(base) || !symbolPart(quote) {
		return "", "", "", fmt.Errorf("invalid market symbol %q", raw)
	}
	return base, quote, base + "-" + quote, nil
}

func symbolPart(part string) bool {
	return part != "" && strings.IndexFunc(part, func(r rune) bool {
		return (r < 'A' || r > 'Z') && (r < '0' || r > '9')
	}) == -1
}

func ToExchangeSymbol(ex Exchange, market MarketType, canonical string) (string, error) {
	if market != MarketSpot && market != MarketPerp {
		return "", fmt.Errorf("unsupported market %q", market)
	}
	base, quote, symbol, err := NormalizeSymbol(canonical)
	if err != nil {
		return "", err
	}
	switch ex {
	case ExchangeOKX:
		if market == MarketPerp {
			return symbol + "-SWAP", nil
		}
		return symbol, nil
	case ExchangeBinance, ExchangeBitget:
		return base + quote, nil
	default:
		return "", fmt.Errorf("unsupported exchange %q", ex)
	}
}

// FromExchangeSymbol returns an empty string when the native symbol cannot be normalized.
func FromExchangeSymbol(ex Exchange, market MarketType, native string) string {
	if market != MarketSpot && market != MarketPerp {
		return ""
	}
	switch ex {
	case ExchangeOKX:
		if market == MarketPerp {
			native = strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(native)), "-SWAP")
		}
	case ExchangeBinance, ExchangeBitget:
	default:
		return ""
	}
	_, _, symbol, _ := NormalizeSymbol(native)
	return symbol
}

var intervalDurations = map[string]time.Duration{
	"1m": time.Minute, "3m": 3 * time.Minute, "5m": 5 * time.Minute,
	"15m": 15 * time.Minute, "30m": 30 * time.Minute,
	"1h": time.Hour, "2h": 2 * time.Hour, "4h": 4 * time.Hour,
	"6h": 6 * time.Hour, "12h": 12 * time.Hour, "1d": 24 * time.Hour, "1w": 168 * time.Hour,
}

var bitgetSpotIntervals = map[string]string{
	"1m": "1min", "3m": "3min", "5m": "5min", "15m": "15min", "30m": "30min",
	"1h": "1h", "4h": "4h", "6h": "6h", "12h": "12h", "1d": "1day", "1w": "1week",
}

// IntervalDuration returns zero for an unsupported canonical interval.
func IntervalDuration(canonical string) time.Duration {
	return intervalDurations[canonical]
}

// NormalizeInterval converts a canonical interval to the exchange's REST granularity.
func NormalizeInterval(ex Exchange, market MarketType, canonical string) (string, error) {
	if market != MarketSpot && market != MarketPerp {
		return "", fmt.Errorf("unsupported market %q", market)
	}
	if IntervalDuration(canonical) == 0 {
		return "", fmt.Errorf("unsupported interval %q", canonical)
	}
	native := canonical
	switch ex {
	case ExchangeOKX:
		if !strings.HasSuffix(canonical, "m") {
			native = strings.ToUpper(canonical)
		}
	case ExchangeBinance:
	case ExchangeBitget:
		if market == MarketSpot {
			native = bitgetSpotIntervals[canonical]
		} else if !strings.HasSuffix(canonical, "m") {
			native = strings.ToUpper(canonical)
		}
	default:
		return "", fmt.Errorf("unsupported exchange %q", ex)
	}
	if native == "" {
		return "", fmt.Errorf("%s %s does not offer interval %q", ex, market, canonical)
	}
	return native, nil
}
