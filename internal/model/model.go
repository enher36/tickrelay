// Package model defines the gateway's exchange-independent market data.
package model

type Exchange string

const (
	ExchangeOKX     Exchange = "okx"
	ExchangeBinance Exchange = "binance"
	ExchangeBitget  Exchange = "bitget"
)

type MarketType string

const (
	MarketSpot MarketType = "spot"
	MarketPerp MarketType = "perp"
)

type Channel string

const (
	ChannelTicker      Channel = "ticker"
	ChannelKline       Channel = "kline"
	ChannelOrderBook   Channel = "orderbook"
	ChannelFundingRate Channel = "funding_rate"
)

// Timestamps are Unix milliseconds. ChangePct24h is in percentage points.
type Ticker struct {
	Exchange       Exchange   `json:"exchange"`
	Market         MarketType `json:"market"`
	Symbol         string     `json:"symbol"`
	Last           float64    `json:"last"`
	Bid            float64    `json:"bid"`
	BidSize        float64    `json:"bid_size"`
	Ask            float64    `json:"ask"`
	AskSize        float64    `json:"ask_size"`
	Open24h        float64    `json:"open_24h"`
	High24h        float64    `json:"high_24h"`
	Low24h         float64    `json:"low_24h"`
	Volume24h      float64    `json:"volume_24h"`
	QuoteVolume24h float64    `json:"quote_volume_24h"`
	ChangePct24h   float64    `json:"change_pct_24h"`
	Timestamp      int64      `json:"timestamp"`
}

type Kline struct {
	Exchange    Exchange   `json:"exchange"`
	Market      MarketType `json:"market"`
	Symbol      string     `json:"symbol"`
	Interval    string     `json:"interval"`
	OpenTime    int64      `json:"open_time"`
	CloseTime   int64      `json:"close_time"`
	Open        float64    `json:"open"`
	High        float64    `json:"high"`
	Low         float64    `json:"low"`
	Close       float64    `json:"close"`
	Volume      float64    `json:"volume"`
	QuoteVolume float64    `json:"quote_volume"`
	Closed      bool       `json:"closed"`
}

type PriceLevel struct {
	Price float64 `json:"price"`
	Size  float64 `json:"size"`
}

type OrderBook struct {
	Exchange  Exchange     `json:"exchange"`
	Market    MarketType   `json:"market"`
	Symbol    string       `json:"symbol"`
	Bids      []PriceLevel `json:"bids"`
	Asks      []PriceLevel `json:"asks"`
	Timestamp int64        `json:"timestamp"`
	Sequence  int64        `json:"sequence"`
}

// Rate and NextRate are decimal fractions.
type FundingRate struct {
	Exchange        Exchange   `json:"exchange"`
	Market          MarketType `json:"market"`
	Symbol          string     `json:"symbol"`
	Rate            float64    `json:"rate"`
	NextRate        float64    `json:"next_rate"`
	MarkPrice       float64    `json:"mark_price"`
	IndexPrice      float64    `json:"index_price"`
	FundingTime     int64      `json:"funding_time"`
	NextFundingTime int64      `json:"next_funding_time"`
	Timestamp       int64      `json:"timestamp"`
}

const (
	StreamTypeData  = "data"
	StreamTypeAck   = "ack"
	StreamTypeError = "error"
	StreamTypePong  = "pong"
)

type StreamMessage struct {
	Type      string     `json:"type"`
	Exchange  Exchange   `json:"exchange,omitempty"`
	Market    MarketType `json:"market,omitempty"`
	Channel   Channel    `json:"channel,omitempty"`
	Symbol    string     `json:"symbol,omitempty"`
	Data      any        `json:"data,omitempty"`
	Timestamp int64      `json:"timestamp"`
	Error     string     `json:"error,omitempty"`
}

type APIResponse[T any] struct {
	Code    int     `json:"code"`
	Message string  `json:"message"`
	Data    T       `json:"data"`
	Meta    APIMeta `json:"meta"`
}

type APIMeta struct {
	Exchange   Exchange   `json:"exchange,omitempty"`
	Market     MarketType `json:"market,omitempty"`
	Cached     bool       `json:"cached"`
	LatencyMs  int64      `json:"latency_ms"`
	ServerTime int64      `json:"server_time"`
	RequestID  string     `json:"request_id,omitempty"`
}
