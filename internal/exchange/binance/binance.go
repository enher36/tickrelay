// Package binance adapts Binance spot and USD-M perpetual public market data.
package binance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/model"
)

const name = model.ExchangeBinance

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
	return a.client.GetJSON(ctx, name, exchange.RESTBase(a.cfg, market), path, params, dest)
}

func marketPath(market model.MarketType, endpoint string) string {
	if market == model.MarketPerp {
		return "/fapi/v1/" + endpoint
	}
	return "/api/v3/" + endpoint
}

type ticker struct {
	Last      exchange.Number  `json:"lastPrice"`
	Bid       exchange.Number  `json:"bidPrice"`
	BidSize   exchange.Number  `json:"bidQty"`
	Ask       exchange.Number  `json:"askPrice"`
	AskSize   exchange.Number  `json:"askQty"`
	Open      exchange.Number  `json:"openPrice"`
	High      exchange.Number  `json:"highPrice"`
	Low       exchange.Number  `json:"lowPrice"`
	Volume    exchange.Number  `json:"volume"`
	Quote     exchange.Number  `json:"quoteVolume"`
	Change    exchange.Number  `json:"priceChangePercent"`
	Timestamp exchange.Integer `json:"closeTime"`
}

func (t ticker) normalize(market model.MarketType, symbol string) model.Ticker {
	return model.Ticker{
		Exchange: name, Market: market, Symbol: symbol, Last: float64(t.Last),
		Bid: float64(t.Bid), BidSize: float64(t.BidSize), Ask: float64(t.Ask), AskSize: float64(t.AskSize),
		Open24h: float64(t.Open), High24h: float64(t.High), Low24h: float64(t.Low),
		Volume24h: float64(t.Volume), QuoteVolume24h: float64(t.Quote), ChangePct24h: float64(t.Change),
		Timestamp: exchange.TimestampOrNow(int64(t.Timestamp)),
	}
}

func (a *Adapter) GetTicker(ctx context.Context, q exchange.TickerQuery) (*model.Ticker, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	var row ticker
	if err := a.get(ctx, q.Market, marketPath(q.Market, "ticker/24hr"), url.Values{"symbol": {native}}, &row); err != nil {
		return nil, err
	}
	value := row.normalize(q.Market, symbol)
	return &value, nil
}

func (a *Adapter) GetKlines(ctx context.Context, q exchange.KlineQuery) ([]model.Kline, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	interval, err := model.NormalizeInterval(name, q.Market, q.Interval)
	if err != nil {
		return nil, err
	}
	if err := exchange.ValidateRange(q.StartTime, q.EndTime); err != nil {
		return nil, err
	}
	maximum := 1000
	if q.Market == model.MarketPerp {
		maximum = 1500
	}
	limit, err := exchange.SizeParam("limit", q.Limit, 100, maximum)
	if err != nil {
		return nil, err
	}
	params := url.Values{"symbol": {native}, "interval": {interval}, "limit": {limit}}
	addBounds(params, q.StartTime, q.EndTime)
	path := marketPath(q.Market, "klines")
	var rows [][]json.RawMessage
	if err := a.get(ctx, q.Market, path, params, &rows); err != nil {
		return nil, err
	}
	result := make([]model.Kline, 0, len(rows))
	template := model.Kline{Exchange: name, Market: q.Market, Symbol: symbol, Interval: q.Interval}
	now := time.Now().UnixMilli()
	for _, row := range rows {
		value, err := exchange.DecodeCandle(row, template, 7, -1, now)
		if err != nil {
			return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "invalid candle", Err: err}
		}
		var end exchange.Integer
		if err := json.Unmarshal(row[6], &end); err != nil || int64(end) < value.OpenTime {
			return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "invalid candle close time", Err: err}
		}
		value.CloseTime, value.Closed = int64(end), now > int64(end)
		if exchange.InRange(value.OpenTime, q.StartTime, q.EndTime) {
			result = append(result, value)
		}
	}
	return result, nil
}

func addBounds(params url.Values, start, end int64) {
	if start > 0 {
		params.Set("startTime", strconv.FormatInt(start, 10))
	}
	if end > 0 {
		params.Set("endTime", strconv.FormatInt(end, 10))
	}
}

type book struct {
	Sequence exchange.Integer    `json:"lastUpdateId"`
	Event    exchange.Integer    `json:"E"`
	Time     exchange.Integer    `json:"T"`
	Bids     [][]exchange.Number `json:"bids"`
	Asks     [][]exchange.Number `json:"asks"`
}

func (b book) normalize(market model.MarketType, symbol string, depth int) (model.OrderBook, error) {
	bids, err := exchange.DecodeLevels(b.Bids)
	if err != nil {
		return model.OrderBook{}, err
	}
	asks, err := exchange.DecodeLevels(b.Asks)
	if err != nil {
		return model.OrderBook{}, err
	}
	timestamp := b.Time
	if timestamp == 0 {
		timestamp = b.Event
	}
	return model.OrderBook{
		Exchange: name, Market: market, Symbol: symbol,
		Bids: exchange.TrimDepth(bids, depth), Asks: exchange.TrimDepth(asks, depth),
		Timestamp: exchange.TimestampOrNow(int64(timestamp)), Sequence: int64(b.Sequence),
	}, nil
}

func (a *Adapter) GetOrderBook(ctx context.Context, q exchange.OrderBookQuery) (*model.OrderBook, error) {
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
	if err != nil {
		return nil, err
	}
	maximum := 5000
	if q.Market == model.MarketPerp {
		maximum = 1000
	}
	limit, err := exchange.SizeParam("depth", q.Depth, 20, maximum)
	if err != nil {
		return nil, err
	}
	if q.Market == model.MarketPerp && q.Depth > 0 {
		for _, allowed := range []int{5, 10, 20, 50, 100, 500, 1000} {
			if q.Depth <= allowed {
				limit = strconv.Itoa(allowed)
				break
			}
		}
	}
	path := marketPath(q.Market, "depth")
	var row book
	if err := a.get(ctx, q.Market, path, url.Values{"symbol": {native}, "limit": {limit}}, &row); err != nil {
		return nil, err
	}
	value, err := row.normalize(q.Market, symbol, q.Depth)
	if err != nil {
		return nil, &exchange.UpstreamError{Exchange: name, Endpoint: path, Message: "invalid order book", Err: err}
	}
	return &value, nil
}

type funding struct {
	Rate     exchange.Number  `json:"fundingRate"`
	Last     exchange.Number  `json:"lastFundingRate"`
	Mark     exchange.Number  `json:"markPrice"`
	Index    exchange.Number  `json:"indexPrice"`
	Time     exchange.Integer `json:"fundingTime"`
	NextTime exchange.Integer `json:"nextFundingTime"`
	Observed exchange.Integer `json:"time"`
}

func (a *Adapter) GetFundingRate(ctx context.Context, q exchange.FundingRateQuery) ([]model.FundingRate, error) {
	if q.Market != model.MarketPerp {
		return nil, errors.New("Binance funding rates require the perp market")
	}
	symbol, native, err := exchange.ResolveSymbol(name, q.Market, q.Symbol)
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
	params := url.Values{"symbol": {native}}
	if !q.IsHistory() {
		var row funding
		if err := a.get(ctx, q.Market, "/fapi/v1/premiumIndex", params, &row); err != nil {
			return nil, err
		}
		return []model.FundingRate{{
			Exchange: name, Market: q.Market, Symbol: symbol, Rate: float64(row.Last),
			MarkPrice: float64(row.Mark), IndexPrice: float64(row.Index),
			NextFundingTime: int64(row.NextTime), Timestamp: exchange.TimestampOrNow(int64(row.Observed)),
		}}, nil
	}
	params.Set("limit", limit)
	addBounds(params, q.StartTime, q.EndTime)
	var rows []funding
	if err := a.get(ctx, q.Market, "/fapi/v1/fundingRate", params, &rows); err != nil {
		return nil, err
	}
	result := make([]model.FundingRate, 0, len(rows))
	for _, row := range rows {
		if exchange.InRange(int64(row.Time), q.StartTime, q.EndTime) {
			result = append(result, model.FundingRate{
				Exchange: name, Market: q.Market, Symbol: symbol, Rate: float64(row.Rate),
				MarkPrice: float64(row.Mark), FundingTime: int64(row.Time), Timestamp: int64(row.Time),
			})
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].FundingTime < result[j].FundingTime })
	return result, nil
}

func (a *Adapter) StreamWS(ctx context.Context, sub exchange.WSSubscription, onMessage func(*model.StreamMessage)) error {
	symbol, native, err := exchange.ResolveSymbol(name, sub.Market, sub.Symbol)
	if err != nil {
		return err
	}
	if onMessage == nil {
		return errors.New("nil websocket callback")
	}
	depth := sub.Depth
	var channel string
	switch sub.Channel {
	case model.ChannelTicker:
		channel = "ticker"
	case model.ChannelKline:
		interval, err := model.NormalizeInterval(name, sub.Market, sub.Interval)
		if err != nil {
			return err
		}
		channel = "kline_" + interval
	case model.ChannelOrderBook:
		if depth < 0 || depth > 20 {
			return errors.New("Binance websocket depth must be between 0 and 20")
		}
		if depth == 0 {
			depth = 20
		}
		for _, allowed := range []int{5, 10, 20} {
			if depth <= allowed {
				channel = fmt.Sprintf("depth%d@100ms", allowed)
				break
			}
		}
	case model.ChannelFundingRate:
		if sub.Market != model.MarketPerp {
			return errors.New("Binance funding rates require the perp market")
		}
		channel = "markPrice@1s"
	default:
		return fmt.Errorf("unsupported Binance channel %q", sub.Channel)
	}
	endpoint := exchange.WSBase(a.cfg, sub.Market)
	if sub.Market == model.MarketPerp {
		endpoint, err = futuresEndpoint(endpoint, sub.Channel)
		if err != nil {
			return err
		}
	}
	params := []string{strings.ToLower(native) + "@" + channel}
	request := map[string]any{"method": "SUBSCRIBE", "params": params, "id": 1}
	emit := exchange.StreamEmitter(name, sub, symbol, onMessage)
	return a.client.RunWS(ctx, endpoint, request, false, func(raw []byte) error {
		var event struct {
			Code   json.RawMessage `json:"code"`
			Msg    string          `json:"msg"`
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(raw, &event); err != nil {
			return fmt.Errorf("decode Binance websocket frame: %w", err)
		}
		if len(event.Code) > 0 {
			message := strings.TrimSpace(string(event.Code) + " " + event.Msg)
			emit(model.StreamTypeError, 0, nil, message)
			return fmt.Errorf("Binance websocket error: %s", message)
		}
		if len(event.Result) > 0 {
			emit(model.StreamTypeAck, 0, nil, "")
			return nil
		}
		payload, timestamp, err := streamData(raw, sub, symbol, depth)
		if err != nil {
			return fmt.Errorf("decode Binance %s: %w", channel, err)
		}
		emit(model.StreamTypeData, timestamp, payload, "")
		return nil
	})
}

func futuresEndpoint(endpoint string, channel model.Channel) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	switch u.Path {
	case "/market/ws", "/public/ws":
	case "/ws":
		if u.Hostname() != "fstream.binance.com" {
			return endpoint, nil
		}
	default:
		return endpoint, nil
	}
	u.Path = "/market/ws"
	if channel == model.ChannelOrderBook {
		u.Path = "/public/ws"
	}
	u.RawPath = ""
	return u.String(), nil
}

func streamData(raw []byte, sub exchange.WSSubscription, symbol string, depth int) (any, int64, error) {
	switch sub.Channel {
	case model.ChannelTicker:
		var row struct {
			Last   exchange.Number  `json:"c"`
			Bid    exchange.Number  `json:"b"`
			BidQty exchange.Number  `json:"B"`
			Ask    exchange.Number  `json:"a"`
			AskQty exchange.Number  `json:"A"`
			Open   exchange.Number  `json:"o"`
			High   exchange.Number  `json:"h"`
			Low    exchange.Number  `json:"l"`
			Volume exchange.Number  `json:"v"`
			Quote  exchange.Number  `json:"q"`
			Change exchange.Number  `json:"P"`
			Event  exchange.Integer `json:"E"`
			// Preserve exact key matching for case-insensitive encoding/json fallback.
			EventType     json.RawMessage `json:"e"`
			PriceChange   json.RawMessage `json:"p"`
			LastTradeSize json.RawMessage `json:"Q"`
			WindowStart   json.RawMessage `json:"O"`
			WindowEnd     json.RawMessage `json:"C"`
		}
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value := ticker{
			Last: row.Last, Bid: row.Bid, BidSize: row.BidQty, Ask: row.Ask, AskSize: row.AskQty,
			Open: row.Open, High: row.High, Low: row.Low, Volume: row.Volume, Quote: row.Quote,
			Change: row.Change, Timestamp: row.Event,
		}.normalize(sub.Market, symbol)
		return value, value.Timestamp, nil
	case model.ChannelKline:
		var row struct {
			Event     exchange.Integer `json:"E"`
			EventType json.RawMessage  `json:"e"`
			Kline     struct {
				Start       exchange.Integer `json:"t"`
				End         exchange.Integer `json:"T"`
				Open        exchange.Number  `json:"o"`
				High        exchange.Number  `json:"h"`
				Low         exchange.Number  `json:"l"`
				Close       exchange.Number  `json:"c"`
				Volume      exchange.Number  `json:"v"`
				Quote       exchange.Number  `json:"q"`
				Closed      bool             `json:"x"`
				TakerVolume json.RawMessage  `json:"V"`
				TakerQuote  json.RawMessage  `json:"Q"`
			} `json:"k"`
		}
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		k := row.Kline
		value := model.Kline{
			Exchange: name, Market: sub.Market, Symbol: symbol, Interval: sub.Interval,
			OpenTime: int64(k.Start), CloseTime: int64(k.End), Open: float64(k.Open),
			High: float64(k.High), Low: float64(k.Low), Close: float64(k.Close),
			Volume: float64(k.Volume), QuoteVolume: float64(k.Quote), Closed: k.Closed,
		}
		return value, int64(row.Event), nil
	case model.ChannelOrderBook:
		var row book
		if sub.Market == model.MarketPerp {
			var payload struct {
				Event     exchange.Integer    `json:"E"`
				EventType json.RawMessage     `json:"e"`
				Time      exchange.Integer    `json:"T"`
				Sequence  exchange.Integer    `json:"u"`
				Bids      [][]exchange.Number `json:"b"`
				Asks      [][]exchange.Number `json:"a"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				return nil, 0, err
			}
			row = book{Event: payload.Event, Time: payload.Time, Sequence: payload.Sequence, Bids: payload.Bids, Asks: payload.Asks}
		} else if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value, err := row.normalize(sub.Market, symbol, depth)
		return value, value.Timestamp, err
	case model.ChannelFundingRate:
		var row struct {
			Event     exchange.Integer `json:"E"`
			EventType json.RawMessage  `json:"e"`
			Next      exchange.Integer `json:"T"`
			Rate      exchange.Number  `json:"r"`
			Mark      exchange.Number  `json:"p"`
			Index     exchange.Number  `json:"i"`
			Settle    json.RawMessage  `json:"P"`
		}
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, 0, err
		}
		value := model.FundingRate{
			Exchange: name, Market: sub.Market, Symbol: symbol, Rate: float64(row.Rate),
			MarkPrice: float64(row.Mark), IndexPrice: float64(row.Index), NextFundingTime: int64(row.Next),
			Timestamp: exchange.TimestampOrNow(int64(row.Event)),
		}
		return value, value.Timestamp, nil
	default:
		return nil, 0, fmt.Errorf("unsupported Binance channel %q", sub.Channel)
	}
}
