package client

import "encoding/json"

type Ticker struct {
	Exchange       string  `json:"exchange"`
	Market         string  `json:"market"`
	Symbol         string  `json:"symbol"`
	Last           float64 `json:"last"`
	Bid            float64 `json:"bid"`
	BidSize        float64 `json:"bid_size"`
	Ask            float64 `json:"ask"`
	AskSize        float64 `json:"ask_size"`
	Open24h        float64 `json:"open_24h"`
	High24h        float64 `json:"high_24h"`
	Low24h         float64 `json:"low_24h"`
	Volume24h      float64 `json:"volume_24h"`
	QuoteVolume24h float64 `json:"quote_volume_24h"`
	ChangePct24h   float64 `json:"change_pct_24h"`
	Timestamp      int64   `json:"timestamp"`
}

type Kline struct {
	Exchange    string  `json:"exchange"`
	Market      string  `json:"market"`
	Symbol      string  `json:"symbol"`
	Interval    string  `json:"interval"`
	OpenTime    int64   `json:"open_time"`
	CloseTime   int64   `json:"close_time"`
	Open        float64 `json:"open"`
	High        float64 `json:"high"`
	Low         float64 `json:"low"`
	Close       float64 `json:"close"`
	Volume      float64 `json:"volume"`
	QuoteVolume float64 `json:"quote_volume"`
	Closed      bool    `json:"closed"`
}

type PriceLevel struct {
	Price float64 `json:"price"`
	Size  float64 `json:"size"`
}

type OrderBook struct {
	Exchange  string       `json:"exchange"`
	Market    string       `json:"market"`
	Symbol    string       `json:"symbol"`
	Bids      []PriceLevel `json:"bids"`
	Asks      []PriceLevel `json:"asks"`
	Timestamp int64        `json:"timestamp"`
	Sequence  int64        `json:"sequence"`
}

type FundingRate struct {
	Exchange        string  `json:"exchange"`
	Market          string  `json:"market"`
	Symbol          string  `json:"symbol"`
	Rate            float64 `json:"rate"`
	NextRate        float64 `json:"next_rate"`
	MarkPrice       float64 `json:"mark_price"`
	IndexPrice      float64 `json:"index_price"`
	FundingTime     int64   `json:"funding_time"`
	NextFundingTime int64   `json:"next_funding_time"`
	Timestamp       int64   `json:"timestamp"`
}

// StreamMessage.Data can be decoded according to Type and Channel.
type StreamMessage struct {
	Type      string          `json:"type"`
	Exchange  string          `json:"exchange,omitempty"`
	Market    string          `json:"market,omitempty"`
	Channel   string          `json:"channel,omitempty"`
	Symbol    string          `json:"symbol,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	Timestamp int64           `json:"timestamp"`
	Error     string          `json:"error,omitempty"`
}

type Subscription struct {
	Exchange string `json:"exchange"`
	Market   string `json:"market,omitempty"`
	Channel  string `json:"channel"`
	Symbol   string `json:"symbol"`
	Interval string `json:"interval,omitempty"`
	Depth    int    `json:"depth,omitempty"`
}

type APIResponse[T any] struct {
	Code    int     `json:"code"`
	Message string  `json:"message"`
	Data    T       `json:"data"`
	Meta    APIMeta `json:"meta"`
}

type APIMeta struct {
	Exchange   string `json:"exchange,omitempty"`
	Market     string `json:"market,omitempty"`
	Cached     bool   `json:"cached"`
	LatencyMs  int64  `json:"latency_ms"`
	ServerTime int64  `json:"server_time"`
	RequestID  string `json:"request_id,omitempty"`
}

type AggregatedTickers struct {
	Results map[string]Ticker `json:"results"`
	Errors  map[string]string `json:"errors"`
}

type PushJobStatus struct {
	Name       string `json:"name"`
	Enabled    bool   `json:"enabled"`
	Mode       string `json:"mode"`
	SinkType   string `json:"sink_type"`
	Running    bool   `json:"running"`
	QueueDepth int    `json:"queue_depth"`
	Sent       uint64 `json:"sent"`
	Failed     uint64 `json:"failed"`
	Retried    uint64 `json:"retried"`
	Dropped    uint64 `json:"dropped"`
	LastSentAt int64  `json:"last_sent_at"`
	LastError  string `json:"last_error"`
}

type WebhookBatch struct {
	Job    string          `json:"job"`
	SentAt int64           `json:"sent_at"`
	Count  int             `json:"count"`
	Items  []StreamMessage `json:"items"`
}

type HealthStatus struct {
	Status string `json:"status"`
	Time   int64  `json:"time"`
}

type MarketQuery struct {
	Exchange string
	Market   string
	Symbol   string
	NoCache  bool
}

type KlineOptions struct {
	Interval           string
	StartTime, EndTime int64
	Limit              int
}

type FundingRateOptions struct {
	History bool
	Limit   int
}
