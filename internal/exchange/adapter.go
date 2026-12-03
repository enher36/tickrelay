// Package exchange defines the common exchange adapter contract and transports.
package exchange

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/model"
)

type TickerQuery struct {
	Market model.MarketType
	Symbol string
}

type KlineQuery struct {
	Market             model.MarketType
	Symbol             string
	Interval           string
	Limit              int
	StartTime, EndTime int64 // Inclusive Unix milliseconds. Zero omits the bound.
}

type OrderBookQuery struct {
	Market model.MarketType
	Symbol string
	Depth  int
}

type FundingRateQuery struct {
	Market             model.MarketType
	Symbol             string
	History            bool
	Limit              int
	StartTime, EndTime int64 // Inclusive Unix milliseconds. Zero omits the bound.
}

func (q FundingRateQuery) IsHistory() bool {
	return q.History || q.Limit > 1 || q.StartTime != 0 || q.EndTime != 0
}

type WSSubscription struct {
	Exchange model.Exchange
	Market   model.MarketType
	Channel  model.Channel
	Symbol   string
	Interval string
	Depth    int
}

type Adapter interface {
	Name() model.Exchange
	GetTicker(ctx context.Context, q TickerQuery) (*model.Ticker, error)
	GetKlines(ctx context.Context, q KlineQuery) ([]model.Kline, error)
	GetOrderBook(ctx context.Context, q OrderBookQuery) (*model.OrderBook, error)
	GetFundingRate(ctx context.Context, q FundingRateQuery) ([]model.FundingRate, error)
	ResolveProxyBaseURL(scope string) (string, error)
	// StreamWS runs one connection. The callback runs synchronously and should return promptly.
	StreamWS(ctx context.Context, sub WSSubscription, onMessage func(*model.StreamMessage)) error
}

// Registry is immutable after construction. Pass only enabled adapters.
type Registry struct {
	adapters map[model.Exchange]Adapter
}

func NewRegistry(adapters ...Adapter) *Registry {
	r := &Registry{adapters: make(map[model.Exchange]Adapter, len(adapters))}
	for _, adapter := range adapters {
		if adapter != nil {
			r.adapters[adapter.Name()] = adapter
		}
	}
	return r
}

func (r *Registry) Get(ex model.Exchange) (Adapter, bool) {
	adapter, ok := r.adapters[ex]
	return adapter, ok
}

func (r *Registry) All() []Adapter {
	names := r.EnabledExchanges()
	all := make([]Adapter, 0, len(names))
	for _, name := range names {
		all = append(all, r.adapters[name])
	}
	return all
}

func (r *Registry) EnabledExchanges() []model.Exchange {
	names := make([]model.Exchange, 0, len(r.adapters))
	for name := range r.adapters {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	return names
}

func ResolveSymbol(ex model.Exchange, market model.MarketType, raw string) (canonical, native string, err error) {
	_, _, canonical, err = model.NormalizeSymbol(raw)
	if err != nil {
		return "", "", err
	}
	native, err = model.ToExchangeSymbol(ex, market, canonical)
	return canonical, native, err
}

func RESTBase(cfg config.ExchangeConfig, market model.MarketType) string {
	if market == model.MarketPerp {
		return cfg.FuturesBaseURL
	}
	return cfg.SpotBaseURL
}

func WSBase(cfg config.ExchangeConfig, market model.MarketType) string {
	if market == model.MarketPerp {
		return cfg.FuturesWSURL
	}
	return cfg.SpotWSURL
}

func ResolveProxyBaseURL(cfg config.ExchangeConfig, scope string) (string, error) {
	switch scope {
	case "spot", "default":
		return cfg.SpotBaseURL, nil
	case "perp", "futures":
		return cfg.FuturesBaseURL, nil
	default:
		return "", fmt.Errorf("unsupported proxy scope %q", scope)
	}
}

func ValidateRange(start, end int64) error {
	if start < 0 || end < 0 || (end > 0 && start > end) {
		return fmt.Errorf("invalid time range: %d to %d", start, end)
	}
	return nil
}

func InRange(timestamp, start, end int64) bool {
	return (start == 0 || timestamp >= start) && (end == 0 || timestamp <= end)
}

// SizeParam uses the endpoint's default for zero and enforces its upper bound.
func SizeParam(name string, value, defaultValue, maximum int) (string, error) {
	if value < 0 || value > maximum {
		return "", &SizeError{Name: name, Maximum: maximum}
	}
	if value == 0 {
		value = defaultValue
	}
	return strconv.Itoa(value), nil
}

// SizeError reports an invalid limit or depth for an exchange endpoint.
type SizeError struct {
	Name    string
	Maximum int
}

func (e *SizeError) Error() string {
	return fmt.Sprintf("%s must be in 1–%d (or zero for the default)", e.Name, e.Maximum)
}
