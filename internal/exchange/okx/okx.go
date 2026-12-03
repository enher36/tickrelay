// Package okx adapts OKX v5 spot and perpetual public market data.
package okx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/model"
)

const name = model.ExchangeOKX

type Adapter struct {
	cfg    config.ExchangeConfig
	client *exchange.HTTPClient
}

var _ exchange.Adapter = (*Adapter)(nil)

func New(cfg config.ExchangeConfig, client *exchange.HTTPClient) *Adapter {
	return &Adapter{cfg: cfg, client: client}
}

func (*Adapter) Name() model.Exchange { return name }

func (a *Adapter) ResolveProxyBaseURL(scope string) (string, error) {
	return exchange.ResolveProxyBaseURL(a.cfg, scope)
}

func (a *Adapter) get(ctx context.Context, market model.MarketType, path string, params url.Values, dest any) error {
	return a.client.GetEnvelope(ctx, name, exchange.RESTBase(a.cfg, market), path, params, "0", dest)
}

type ticker struct {
	Last      exchange.Number  `json:"last"`
	Bid       exchange.Number  `json:"bidPx"`
	BidSize   exchange.Number  `json:"bidSz"`
	Ask       exchange.Number  `json:"askPx"`
	AskSize   exchange.Number  `json:"askSz"`
	Open      exchange.Number  `json:"open24h"`
	High      exchange.Number  `json:"high24h"`
	Low       exchange.Number  `json:"low24h"`
	Volume    exchange.Number  `json:"vol24h"`
	CcyVolume exchange.Number  `json:"volCcy24h"`
	Timestamp exchange.Integer `json:"ts"`
}

func (t ticker) normalize(market model.MarketType, symbol string) model.Ticker {
	result := model.Ticker{
		Exchange: name, Market: market, Symbol: symbol, Last: float64(t.Last),
		Bid: float64(t.Bid), BidSize: float64(t.BidSize), Ask: float64(t.Ask), AskSize: float64(t.AskSize),
		Open24h: float64(t.Open), High24h: float64(t.High), Low24h: float64(t.Low),
		Volume24h: float64(t.Volume), QuoteVolume24h: float64(t.CcyVolume),
		ChangePct24h: exchange.ChangePercent(float64(t.Last), float64(t.Open)),
		Timestamp:    exchange.TimestampOrNow(int64(t.Timestamp)),
	}
	if market == model.MarketPerp {
		// vol24h counts contracts and volCcy24h is denominated in the base currency.
		result.Volume24h, result.QuoteVolume24h = float64(t.CcyVolume), 0
	}
	return result
}

func (a *Adapter) GetTicker(ctx context.Context, q exchange.TickerQuery) (*model.Ticker, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	var data []ticker
	const path = "/api/v5/market/ticker"
	if err := a.get(ctx, q.Market, path, url.Values{"instId": {native}}, &data); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "empty ticker response"}
	}
	result := data[0].normalize(q.Market, symbol)
	return &result, nil
}

func (a *Adapter) GetKlines(ctx context.Context, q exchange.KlineQuery) ([]model.Kline, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	bar, err := model.NormalizeInterval(name, q.Market, q.Interval)
	if err != nil {
		return nil, err
	}
	if err := exchange.ValidateRange(q.StartTime, q.EndTime); err != nil {
		return nil, err
	}
	path := "/api/v5/market/candles"
	if q.EndTime != 0 && q.EndTime < time.Now().Add(-1440*model.IntervalDuration(q.Interval)).UnixMilli() {
		path = "/api/v5/market/history-candles"
	}
	limit, err := exchange.SizeParam("limit", q.Limit, 100, 300)
	if err != nil {
		return nil, err
	}
	params := url.Values{"instId": {native}, "bar": {bar}, "limit": {limit}}
	addBounds(params, q.StartTime, q.EndTime)
	var rows [][]json.RawMessage
	if err := a.get(ctx, q.Market, path, params, &rows); err != nil {
		return nil, err
	}
	result := make([]model.Kline, 0, len(rows))
	template := model.Kline{Exchange: name, Market: q.Market, Symbol: symbol, Interval: q.Interval}
	for _, row := range rows {
		value, err := candle(row, template)
		if err != nil {
			return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "invalid candle", Err: err}
		}
		if exchange.InRange(value.OpenTime, q.StartTime, q.EndTime) {
			result = append(result, value)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].OpenTime < result[j].OpenTime })
	return result, nil
}

func addBounds(params url.Values, start, end int64) {
	// OKX's before and after cursors are exclusive.
	if start > 0 {
		params.Set("before", strconv.FormatInt(start-1, 10))
	}
	if end > 0 && end < math.MaxInt64 {
		params.Set("after", strconv.FormatInt(end+1, 10))
	}
}

func candle(row []json.RawMessage, template model.Kline) (model.Kline, error) {
	value, err := exchange.DecodeCandle(row, template, 7, 8, 0)
	if err != nil {
		return model.Kline{}, err
	}
	if template.Market == model.MarketPerp {
		var base exchange.Number
		if err := json.Unmarshal(row[6], &base); err != nil {
			return model.Kline{}, err
		}
		value.Volume = float64(base)
	}
	return value, nil
}

type book struct {
	Bids     [][]exchange.Number `json:"bids"`
	Asks     [][]exchange.Number `json:"asks"`
	Time     exchange.Integer    `json:"ts"`
	Sequence exchange.Integer    `json:"seqId"`
	Previous *exchange.Integer   `json:"prevSeqId"`
}

func (b book) normalize(market model.MarketType, symbol string) (model.OrderBook, error) {
	bids, err := exchange.DecodeLevels(b.Bids)
	if err != nil {
		return model.OrderBook{}, err
	}
	asks, err := exchange.DecodeLevels(b.Asks)
	if err != nil {
		return model.OrderBook{}, err
	}
	return model.OrderBook{
		Exchange: name, Market: market, Symbol: symbol, Bids: bids, Asks: asks,
		Timestamp: exchange.TimestampOrNow(int64(b.Time)), Sequence: int64(b.Sequence),
	}, nil
}

func (a *Adapter) GetOrderBook(ctx context.Context, q exchange.OrderBookQuery) (*model.OrderBook, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	size, err := exchange.SizeParam("depth", q.Depth, 20, 400)
	if err != nil {
		return nil, err
	}
	var data []book
	const path = "/api/v5/market/books"
	if err := a.get(ctx, q.Market, path, url.Values{"instId": {native}, "sz": {size}}, &data); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "empty order book response"}
	}
	result, err := data[0].normalize(q.Market, symbol)
	if err != nil {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "invalid order book", Err: err}
	}
	return &result, nil
}

type funding struct {
	Rate     exchange.Number  `json:"fundingRate"`
	RealRate *exchange.Number `json:"realFundingRate"`
	NextRate exchange.Number  `json:"nextFundingRate"`
	Time     exchange.Integer `json:"fundingTime"`
	NextTime exchange.Integer `json:"nextFundingTime"`
	Observed exchange.Integer `json:"ts"`
}

func (f funding) normalize(symbol string, history bool) model.FundingRate {
	value := model.FundingRate{
		Exchange: name, Market: model.MarketPerp, Symbol: symbol, Rate: float64(f.Rate),
		NextRate: float64(f.NextRate), FundingTime: int64(f.Time), NextFundingTime: int64(f.NextTime),
		Timestamp: exchange.TimestampOrNow(int64(f.Observed)),
	}
	if history {
		value.Timestamp = value.FundingTime
		if f.RealRate != nil {
			value.Rate = float64(*f.RealRate)
		}
	}
	return value
}

func (a *Adapter) GetFundingRate(ctx context.Context, q exchange.FundingRateQuery) ([]model.FundingRate, error) {
	if q.Market != model.MarketPerp {
		return nil, errors.New("OKX funding rates require the perp market")
	}
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	if err := exchange.ValidateRange(q.StartTime, q.EndTime); err != nil {
		return nil, err
	}
	history := q.IsHistory()
	path := "/api/v5/public/funding-rate"
	params := url.Values{"instId": {native}}
	limit, err := exchange.SizeParam("limit", q.Limit, 100, 400)
	if err != nil {
		return nil, err
	}
	if history {
		path = "/api/v5/public/funding-rate-history"
		params.Set("limit", limit)
		addBounds(params, q.StartTime, q.EndTime)
	}
	var data []funding
	if err := a.get(ctx, q.Market, path, params, &data); err != nil {
		return nil, err
	}
	if !history && len(data) == 0 {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "empty funding rate response"}
	}
	result := make([]model.FundingRate, 0, len(data))
	for _, row := range data {
		if exchange.InRange(int64(row.Time), q.StartTime, q.EndTime) {
			result = append(result, row.normalize(symbol, history))
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].FundingTime < result[j].FundingTime })
	return result, nil
}

type wsFrame struct {
	Event  string            `json:"event"`
	Code   string            `json:"code"`
	Msg    string            `json:"msg"`
	Action string            `json:"action"`
	Data   []json.RawMessage `json:"data"`
}

func (a *Adapter) StreamWS(ctx context.Context, sub exchange.WSSubscription, onMessage func(*model.StreamMessage)) error {
	symbol, native, err := exchange.ResolveSymbol(name, sub.Market, sub.Symbol)
	if err != nil {
		return err
	}
	if onMessage == nil {
		return errors.New("nil websocket callback")
	}
	channel := ""
	endpoint := exchange.WSBase(a.cfg, sub.Market)
	depth := sub.Depth
	switch sub.Channel {
	case model.ChannelTicker:
		channel = "tickers"
	case model.ChannelKline:
		interval, err := model.NormalizeInterval(name, sub.Market, sub.Interval)
		if err != nil {
			return err
		}
		channel = "candle" + interval
		endpoint, err = candleEndpoint(endpoint)
		if err != nil {
			return err
		}
	case model.ChannelOrderBook:
		if depth < 0 || depth > 400 {
			return errors.New("OKX websocket depth must be between 0 and 400")
		}
		if depth == 0 {
			depth = 5
		}
		channel = "books5"
		if depth > 5 {
			channel = "books"
		}
	case model.ChannelFundingRate:
		if sub.Market != model.MarketPerp {
			return errors.New("OKX funding rates require the perp market")
		}
		channel = "funding-rate"
	default:
		return fmt.Errorf("unsupported OKX channel %q", sub.Channel)
	}

	request := map[string]any{"op": "subscribe", "args": []map[string]string{{"channel": channel, "instId": native}}}
	emit := exchange.StreamEmitter(name, sub, symbol, onMessage)
	var state bookState
	return a.client.RunWS(ctx, endpoint, request, true, func(raw []byte) error {
		if string(raw) == "pong" {
			emit(model.StreamTypePong, 0, nil, "")
			return nil
		}
		var frame wsFrame
		if err := json.Unmarshal(raw, &frame); err != nil {
			return fmt.Errorf("decode OKX websocket frame: %w", err)
		}
		switch frame.Event {
		case "subscribe":
			emit(model.StreamTypeAck, 0, nil, "")
		case "notice":
			if frame.Code != "64008" { // 64008 requests reconnection before a service upgrade.
				return nil
			}
			fallthrough
		case "error":
			message := strings.TrimSpace(frame.Code + " " + frame.Msg)
			emit(model.StreamTypeError, 0, nil, message)
			return fmt.Errorf("OKX websocket %s: %s", frame.Event, message)
		}
		for _, row := range frame.Data {
			if err := ctx.Err(); err != nil {
				return err
			}
			payload, timestamp, err := streamData(row, sub, symbol, depth, channel, frame.Action, &state)
			if err != nil {
				return fmt.Errorf("decode OKX %s: %w", channel, err)
			}
			emit(model.StreamTypeData, timestamp, payload, "")
		}
		return nil
	})
}

func candleEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	// The standard OKX v5 candle channel is hosted on the business endpoint.
	if u.Path == "/ws/v5/public" {
		u.Path = "/ws/v5/business"
		u.RawPath = ""
	}
	return u.String(), nil
}

func streamData(raw json.RawMessage, sub exchange.WSSubscription, symbol string, depth int, channel, action string, state *bookState) (any, int64, error) {
	switch sub.Channel {
	case model.ChannelTicker:
		var row ticker
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value := row.normalize(sub.Market, symbol)
		return value, value.Timestamp, nil
	case model.ChannelKline:
		var row []json.RawMessage
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value, err := candle(row, model.Kline{Exchange: name, Market: sub.Market, Symbol: symbol, Interval: sub.Interval})
		return value, 0, err
	case model.ChannelOrderBook:
		var row book
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value, err := row.normalize(sub.Market, symbol)
		if err != nil {
			return nil, 0, err
		}
		if channel == "books" {
			if err := state.apply(action, row.Previous, &value); err != nil {
				return nil, 0, err
			}
		}
		value.Bids, value.Asks = exchange.TrimDepth(value.Bids, depth), exchange.TrimDepth(value.Asks, depth)
		return value, value.Timestamp, nil
	case model.ChannelFundingRate:
		var row funding
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value := row.normalize(symbol, false)
		return value, value.Timestamp, nil
	default:
		return nil, 0, fmt.Errorf("unsupported OKX channel %q", sub.Channel)
	}
}

type bookState struct {
	bids, asks map[float64]float64
	sequence   int64
}

func (b *bookState) apply(action string, previous *exchange.Integer, value *model.OrderBook) error {
	switch action {
	case "snapshot":
		b.bids, b.asks = make(map[float64]float64), make(map[float64]float64)
	case "update":
		if b.bids == nil || previous == nil || int64(*previous) != b.sequence {
			return errors.New("OKX order book sequence gap")
		}
	default:
		return fmt.Errorf("unsupported OKX order book action %q", action)
	}
	b.sequence = value.Sequence
	value.Bids = applyLevels(b.bids, value.Bids, true)
	value.Asks = applyLevels(b.asks, value.Asks, false)
	return nil
}

func applyLevels(current map[float64]float64, updates []model.PriceLevel, descending bool) []model.PriceLevel {
	for _, level := range updates {
		if level.Size == 0 {
			delete(current, level.Price)
		} else {
			current[level.Price] = level.Size
		}
	}
	levels := make([]model.PriceLevel, 0, len(current))
	for price, size := range current {
		levels = append(levels, model.PriceLevel{Price: price, Size: size})
	}
	sort.Slice(levels, func(i, j int) bool {
		if descending {
			return levels[i].Price > levels[j].Price
		}
		return levels[i].Price < levels[j].Price
	})
	return levels
}
