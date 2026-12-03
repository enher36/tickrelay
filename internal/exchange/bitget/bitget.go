// Package bitget adapts Bitget v2 spot and USDT futures public market data.
package bitget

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

const (
	name    = model.ExchangeBitget
	product = "USDT-FUTURES"
)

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
	if market == model.MarketPerp {
		params.Set("productType", product)
	}
	return a.client.GetEnvelope(ctx, name, exchange.RESTBase(a.cfg, market), path, params, "00000", dest)
}

type ticker struct {
	Last      exchange.Number  `json:"lastPr"`
	Bid       exchange.Number  `json:"bidPr"`
	BidSize   exchange.Number  `json:"bidSz"`
	Ask       exchange.Number  `json:"askPr"`
	AskSize   exchange.Number  `json:"askSz"`
	Open24h   *exchange.Number `json:"open24h"`
	Open      exchange.Number  `json:"open"`
	High      exchange.Number  `json:"high24h"`
	Low       exchange.Number  `json:"low24h"`
	Volume    exchange.Number  `json:"baseVolume"`
	Quote     exchange.Number  `json:"quoteVolume"`
	Change    *exchange.Number `json:"change24h"`
	Timestamp exchange.Integer `json:"ts"`
	Funding   *exchange.Number `json:"fundingRate"`
	Next      exchange.Integer `json:"nextFundingTime"`
	Mark      exchange.Number  `json:"markPrice"`
	Index     exchange.Number  `json:"indexPrice"`
}

func (t ticker) normalize(market model.MarketType, symbol string, observedAt int64) model.Ticker {
	open := t.Open
	if t.Open24h != nil {
		open = *t.Open24h
	}
	change := exchange.ChangePercent(float64(t.Last), float64(open))
	if t.Change != nil {
		change = 100 * float64(*t.Change)
	}
	return model.Ticker{
		Exchange: name, Market: market, Symbol: symbol, Last: float64(t.Last),
		Bid: float64(t.Bid), BidSize: float64(t.BidSize), Ask: float64(t.Ask), AskSize: float64(t.AskSize),
		Open24h: float64(open), High24h: float64(t.High), Low24h: float64(t.Low),
		Volume24h: float64(t.Volume), QuoteVolume24h: float64(t.Quote), ChangePct24h: change,
		Timestamp: timestamp(t.Timestamp, observedAt),
	}
}

func timestamp(value exchange.Integer, fallback int64) int64 {
	if value > 0 {
		return int64(value)
	}
	return exchange.TimestampOrNow(fallback)
}

func (a *Adapter) GetTicker(ctx context.Context, q exchange.TickerQuery) (*model.Ticker, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	path := "/api/v2/spot/market/tickers"
	if q.Market == model.MarketPerp {
		path = "/api/v2/mix/market/ticker"
	}
	var rows []ticker
	if err := a.get(ctx, q.Market, path, url.Values{"symbol": {native}}, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "empty ticker response"}
	}
	value := rows[0].normalize(q.Market, symbol, 0)
	return &value, nil
}

func (a *Adapter) GetKlines(ctx context.Context, q exchange.KlineQuery) ([]model.Kline, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	granularity, err := model.NormalizeInterval(name, q.Market, q.Interval)
	if err != nil {
		return nil, err
	}
	if err := exchange.ValidateRange(q.StartTime, q.EndTime); err != nil {
		return nil, err
	}
	limit, err := exchange.SizeParam("limit", q.Limit, 100, 1000)
	if err != nil {
		return nil, err
	}
	path := "/api/v2/spot/market/candles"
	if q.Market == model.MarketPerp {
		path = "/api/v2/mix/market/candles"
	}
	params := url.Values{"symbol": {native}, "granularity": {granularity}, "limit": {limit}}
	if q.StartTime > 0 {
		params.Set("startTime", strconv.FormatInt(q.StartTime, 10))
	}
	if q.EndTime > 0 {
		params.Set("endTime", strconv.FormatInt(q.EndTime, 10))
	}
	var rows [][]json.RawMessage
	if err := a.get(ctx, q.Market, path, params, &rows); err != nil {
		return nil, err
	}
	result := make([]model.Kline, 0, len(rows))
	template := model.Kline{Exchange: name, Market: q.Market, Symbol: symbol, Interval: q.Interval}
	observedAt := time.Now().UnixMilli()
	for _, row := range rows {
		value, err := candle(row, template, observedAt)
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

func candle(row []json.RawMessage, template model.Kline, observedAt int64) (model.Kline, error) {
	quoteIndex := 6
	if template.Market == model.MarketSpot {
		// Spot sends USDT-converted volume before the volume in the market's quote currency.
		quoteIndex = 7
	}
	return exchange.DecodeCandle(row, template, quoteIndex, -1, observedAt)
}

type book struct {
	Bids     [][]exchange.Number `json:"bids"`
	Asks     [][]exchange.Number `json:"asks"`
	Time     exchange.Integer    `json:"ts"`
	Sequence exchange.Integer    `json:"seq"`
}

func (b book) normalize(market model.MarketType, symbol string, depth int, observedAt int64) (model.OrderBook, error) {
	bids, err := exchange.DecodeLevels(b.Bids)
	if err != nil {
		return model.OrderBook{}, err
	}
	asks, err := exchange.DecodeLevels(b.Asks)
	if err != nil {
		return model.OrderBook{}, err
	}
	return model.OrderBook{
		Exchange: name, Market: market, Symbol: symbol,
		Bids: exchange.TrimDepth(bids, depth), Asks: exchange.TrimDepth(asks, depth),
		Timestamp: timestamp(b.Time, observedAt), Sequence: int64(b.Sequence),
	}, nil
}

func (a *Adapter) GetOrderBook(ctx context.Context, q exchange.OrderBookQuery) (*model.OrderBook, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	maximum := 150
	if q.Market == model.MarketPerp {
		maximum = 100
	}
	limit, err := exchange.SizeParam("depth", q.Depth, 20, maximum)
	if err != nil {
		return nil, err
	}
	depth := q.Depth
	if depth == 0 {
		depth = 20
	}
	path := "/api/v2/spot/market/orderbook"
	params := url.Values{"symbol": {native}, "limit": {limit}}
	if q.Market == model.MarketPerp {
		path = "/api/v2/mix/market/merge-depth"
		params.Set("precision", "scale0")
		for _, allowed := range []int{1, 5, 50, 100} {
			if depth <= allowed {
				params.Set("limit", strconv.Itoa(allowed))
				break
			}
		}
	}
	var row book
	if err := a.get(ctx, q.Market, path, params, &row); err != nil {
		return nil, err
	}
	value, err := row.normalize(q.Market, symbol, depth, 0)
	if err != nil {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "invalid order book", Err: err}
	}
	return &value, nil
}

type funding struct {
	Rate     exchange.Number  `json:"fundingRate"`
	Mark     exchange.Number  `json:"markPrice"`
	Index    exchange.Number  `json:"indexPrice"`
	Time     exchange.Integer `json:"fundingTime"`
	Next     exchange.Integer `json:"nextUpdate"`
	Observed exchange.Integer `json:"ts"`
}

func (a *Adapter) GetFundingRate(ctx context.Context, q exchange.FundingRateQuery) ([]model.FundingRate, error) {
	if q.Market != model.MarketPerp {
		return nil, errors.New("Bitget funding rates require the perp market")
	}
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	if err := exchange.ValidateRange(q.StartTime, q.EndTime); err != nil {
		return nil, err
	}
	limit, err := exchange.SizeParam("limit", q.Limit, 100, 100)
	if err != nil {
		return nil, err
	}
	params := url.Values{"symbol": {native}}
	if q.IsHistory() {
		return a.fundingHistory(ctx, q, params, symbol, limit)
	}
	var rows []funding
	const path = "/api/v2/mix/market/current-fund-rate"
	if err := a.get(ctx, q.Market, path, params, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "empty funding rate response"}
	}
	row := rows[0]
	return []model.FundingRate{{
		Exchange: name, Market: q.Market, Symbol: symbol, Rate: float64(row.Rate),
		MarkPrice: float64(row.Mark), IndexPrice: float64(row.Index), FundingTime: int64(row.Time),
		NextFundingTime: int64(row.Next), Timestamp: timestamp(row.Observed, 0),
	}}, nil
}

func (a *Adapter) fundingHistory(ctx context.Context, q exchange.FundingRateQuery, params url.Values, symbol, limit string) ([]model.FundingRate, error) {
	const path = "/api/v2/mix/market/history-fund-rate"
	wanted, _ := strconv.Atoi(limit)
	pageSize := wanted
	if q.StartTime > 0 || q.EndTime > 0 {
		pageSize = 100
	}
	params.Set("pageSize", strconv.Itoa(pageSize))
	result := make([]model.FundingRate, 0, wanted)
	oldest := int64(math.MaxInt64)
	for page := 1; len(result) < wanted; page++ {
		params.Set("pageNo", strconv.Itoa(page))
		var rows []funding
		if err := a.get(ctx, q.Market, path, params, &rows); err != nil {
			return nil, err
		}
		previous := oldest
		sort.Slice(rows, func(i, j int) bool { return rows[i].Time > rows[j].Time })
		for _, row := range rows {
			t := int64(row.Time)
			if t <= 0 || t >= oldest {
				continue
			}
			oldest = t
			if exchange.InRange(t, q.StartTime, q.EndTime) {
				result = append(result, model.FundingRate{
					Exchange: name, Market: q.Market, Symbol: symbol, Rate: float64(row.Rate),
					MarkPrice: float64(row.Mark), IndexPrice: float64(row.Index), FundingTime: t, Timestamp: t,
				})
				if len(result) == wanted {
					break
				}
			}
		}
		if len(rows) < pageSize || oldest == previous || oldest <= q.StartTime {
			break
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].FundingTime < result[j].FundingTime })
	return result, nil
}

type wsFrame struct {
	Event string            `json:"event"`
	Code  json.RawMessage   `json:"code"`
	Msg   string            `json:"msg"`
	Time  exchange.Integer  `json:"ts"`
	Data  []json.RawMessage `json:"data"`
}

func (a *Adapter) StreamWS(ctx context.Context, sub exchange.WSSubscription, onMessage func(*model.StreamMessage)) error {
	symbol, native, err := exchange.ResolveSymbol(name, sub.Market, sub.Symbol)
	if err != nil {
		return err
	}
	if onMessage == nil {
		return errors.New("nil websocket callback")
	}
	instrument := "SPOT"
	if sub.Market == model.MarketPerp {
		instrument = product
	}
	depth := sub.Depth
	channel := "ticker"
	switch sub.Channel {
	case model.ChannelTicker:
	case model.ChannelFundingRate:
		if sub.Market != model.MarketPerp {
			return errors.New("Bitget funding rates require the perp market")
		}
		// The perpetual ticker carries funding, mark/index prices and the settlement time.
	case model.ChannelKline:
		interval, err := model.NormalizeInterval(name, model.MarketPerp, sub.Interval)
		if err != nil {
			return err
		}
		if sub.Market == model.MarketSpot {
			if _, err := model.NormalizeInterval(name, sub.Market, sub.Interval); err != nil {
				return err
			}
		}
		channel = "candle" + interval
	case model.ChannelOrderBook:
		if depth < 0 || depth > 15 {
			return errors.New("Bitget websocket depth must be between 0 and 15")
		}
		if depth == 0 {
			depth = 5
		}
		channel = "books5"
		if depth > 5 {
			channel = "books15"
		}
	default:
		return fmt.Errorf("unsupported Bitget channel %q", sub.Channel)
	}
	request := map[string]any{"op": "subscribe", "args": []map[string]string{{
		"instType": instrument, "channel": channel, "instId": native,
	}}}
	emit := exchange.StreamEmitter(name, sub, symbol, onMessage)
	return a.client.RunWS(ctx, exchange.WSBase(a.cfg, sub.Market), request, true, func(raw []byte) error {
		if string(raw) == "pong" {
			emit(model.StreamTypePong, 0, nil, "")
			return nil
		}
		var frame wsFrame
		if err := json.Unmarshal(raw, &frame); err != nil {
			return fmt.Errorf("decode Bitget websocket frame: %w", err)
		}
		switch frame.Event {
		case "subscribe":
			emit(model.StreamTypeAck, int64(frame.Time), nil, "")
		case "error":
			message := strings.TrimSpace(strings.Trim(string(frame.Code), "\"") + " " + frame.Msg)
			emit(model.StreamTypeError, int64(frame.Time), nil, message)
			return fmt.Errorf("Bitget websocket error: %s", message)
		}
		observedAt := exchange.TimestampOrNow(int64(frame.Time))
		for _, row := range frame.Data {
			if err := ctx.Err(); err != nil {
				return err
			}
			payload, timestamp, err := streamData(row, sub, symbol, depth, observedAt)
			if err != nil {
				return fmt.Errorf("decode Bitget %s: %w", channel, err)
			}
			emit(model.StreamTypeData, timestamp, payload, "")
		}
		return nil
	})
}

func streamData(raw json.RawMessage, sub exchange.WSSubscription, symbol string, depth int, observedAt int64) (any, int64, error) {
	switch sub.Channel {
	case model.ChannelTicker, model.ChannelFundingRate:
		var row ticker
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		if sub.Channel == model.ChannelTicker {
			value := row.normalize(sub.Market, symbol, observedAt)
			return value, value.Timestamp, nil
		}
		if row.Funding == nil {
			return nil, 0, errors.New("missing futures ticker funding rate")
		}
		value := model.FundingRate{
			Exchange: name, Market: sub.Market, Symbol: symbol, Rate: float64(*row.Funding),
			MarkPrice: float64(row.Mark), IndexPrice: float64(row.Index),
			NextFundingTime: int64(row.Next), Timestamp: timestamp(row.Timestamp, observedAt),
		}
		return value, value.Timestamp, nil
	case model.ChannelKline:
		var row []json.RawMessage
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value, err := candle(row, model.Kline{Exchange: name, Market: sub.Market, Symbol: symbol, Interval: sub.Interval}, observedAt)
		return value, observedAt, err
	case model.ChannelOrderBook:
		var row book
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value, err := row.normalize(sub.Market, symbol, depth, observedAt)
		return value, value.Timestamp, err
	default:
		return nil, 0, fmt.Errorf("unsupported Bitget channel %q", sub.Channel)
	}
}
