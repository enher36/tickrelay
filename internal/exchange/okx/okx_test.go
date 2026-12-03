package okx

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/config"
	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/model"
	"github.com/gorilla/websocket"
)

const fixtureTime = 1700000000000

func newMock(t *testing.T, handler http.HandlerFunc) *Adapter {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	defaults := config.Default()
	cfg := defaults.Exchanges.OKX
	cfg.SpotBaseURL, cfg.FuturesBaseURL = server.URL, server.URL
	cfg.SpotWSURL = "ws" + strings.TrimPrefix(server.URL, "http") + "/ws/v5/public"
	cfg.FuturesWSURL = cfg.SpotWSURL
	client, err := exchange.NewHTTPClient(defaults.Outbound, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return New(cfg, client)
}

func TestREST(t *testing.T) {
	a := newMock(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var data string
		switch r.URL.Path {
		case "/api/v5/market/ticker":
			if q.Get("instId") != "BTC-USDT" && q.Get("instId") != "BTC-USDT-SWAP" {
				t.Errorf("ticker instrument = %q", q.Get("instId"))
			}
			data = `[{"instId":"BTC-USDT","last":"110","bidPx":"109","bidSz":"2","askPx":"111","askSz":"3","open24h":"100","high24h":"120","low24h":"90","vol24h":"15","volCcy24h":"1500","ts":"1700000000000"}]`
		case "/api/v5/market/candles":
			if q.Get("bar") != "1H" || q.Get("limit") != "2" {
				t.Errorf("current candle params = %v", q)
			}
			data = `[["1700003600000","100","115","90","110","3","2","320","0"],["1700000000000","90","105","80","100","4","3","380","1"]]`
		case "/api/v5/market/history-candles":
			if q.Get("after") != "1700000000001" || q.Get("before") != "1699999999999" || q.Get("instId") != "BTC-USDT-SWAP" {
				t.Errorf("history candle params = %v", q)
			}
			data = `[["1700000000000","100","115","90","110","3","2","320","1"]]`
		case "/api/v5/market/books":
			if q.Get("sz") != "5" || q.Get("instId") != "BTC-USDT-SWAP" {
				t.Errorf("order book params = %v", q)
			}
			data = `[{"bids":[["109","2","0","2"]],"asks":[["111","3","0","1"]],"ts":"1700000000000","seqId":9007199254740993}]`
		case "/api/v5/public/funding-rate":
			data = `[{"instId":"BTC-USDT-SWAP","fundingRate":"0.0001","nextFundingRate":"0.0002","fundingTime":"1700000000000","nextFundingTime":"1700028800000","ts":"1699999999999"}]`
		case "/api/v5/public/funding-rate-history":
			if q.Get("limit") != "2" || q.Get("instId") != "BTC-USDT-SWAP" {
				t.Errorf("funding history params = %v", q)
			}
			data = `[{"fundingRate":"0.0002","realFundingRate":"0.0001","fundingTime":"1700000000000"}]`
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		fmt.Fprintf(w, `{"code":"0","msg":"","data":%s}`, data)
	})
	ctx := context.Background()
	for _, m := range []model.MarketType{model.MarketSpot, model.MarketPerp} {
		ticker, err := a.GetTicker(ctx, exchange.TickerQuery{Market: m, Symbol: "btcusdt"})
		if err != nil || ticker.Symbol != "BTC-USDT" || ticker.Last != 110 || ticker.BidSize != 2 || ticker.Timestamp != fixtureTime {
			t.Fatalf("%s ticker = %+v, %v", m, ticker, err)
		}
		if m == model.MarketSpot && (ticker.Volume24h != 15 || ticker.QuoteVolume24h != 1500) ||
			m == model.MarketPerp && (ticker.Volume24h != 1500 || ticker.QuoteVolume24h != 0) {
			t.Errorf("%s ticker volumes = %+v", m, ticker)
		}
	}
	candles, err := a.GetKlines(ctx, exchange.KlineQuery{Market: model.MarketSpot, Symbol: "BTC-USDT", Interval: "1h", Limit: 2})
	if err != nil || len(candles) != 2 || candles[0].OpenTime != fixtureTime || !candles[0].Closed ||
		candles[1].Closed || candles[1].QuoteVolume != 320 {
		t.Fatalf("current candles = %+v, %v", candles, err)
	}
	candles, err = a.GetKlines(ctx, exchange.KlineQuery{
		Market: model.MarketPerp, Symbol: "BTC-USDT", Interval: "1h", StartTime: fixtureTime, EndTime: fixtureTime,
	})
	if err != nil || len(candles) != 1 || candles[0].Volume != 2 || candles[0].OpenTime != fixtureTime {
		t.Fatalf("history candles = %+v, %v", candles, err)
	}
	book, err := a.GetOrderBook(ctx, exchange.OrderBookQuery{Market: model.MarketPerp, Symbol: "BTC-USDT", Depth: 5})
	if err != nil || len(book.Bids) != 1 || book.Bids[0].Price != 109 || book.Sequence != 9007199254740993 {
		t.Fatalf("book = %+v, %v", book, err)
	}
	funding, err := a.GetFundingRate(ctx, exchange.FundingRateQuery{Market: model.MarketPerp, Symbol: "BTC-USDT"})
	if err != nil || len(funding) != 1 || funding[0].NextRate != .0002 || funding[0].NextFundingTime != 1700028800000 {
		t.Fatalf("current funding = %+v, %v", funding, err)
	}
	funding, err = a.GetFundingRate(ctx, exchange.FundingRateQuery{Market: model.MarketPerp, Symbol: "BTC-USDT", Limit: 2})
	if err != nil || len(funding) != 1 || funding[0].Rate != .0001 || funding[0].Timestamp != fixtureTime {
		t.Fatalf("historical funding = %+v, %v", funding, err)
	}
}

func TestWebSocket(t *testing.T) {
	for _, tc := range []struct {
		channel model.Channel
		wire    string
		path    string
		depth   int
		frames  []string
		verify  func(*model.StreamMessage) bool
	}{
		{model.ChannelTicker, "tickers", "/ws/v5/public", 0,
			[]string{`{"data":[{"last":"110","askPx":"111","ts":"1700000000000"}]}`},
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.Ticker)
				return ok && v.Last == 110 && m.Timestamp == fixtureTime
			}},
		{model.ChannelKline, "candle1H", "/ws/v5/business", 0,
			[]string{`{"data":[["1700000000000","90","110","80","105","9","3","300","1"]]}`},
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.Kline)
				return ok && v.Volume == 3 && v.Closed && v.Interval == "1h"
			}},
		{model.ChannelOrderBook, "books", "/ws/v5/public", 10, []string{
			`{"action":"snapshot","data":[{"bids":[["100","2","0","1"],["99","3","0","1"]],"asks":[["101","2","0","1"]],"ts":"1700000000000","prevSeqId":-1,"seqId":7}]}`,
			`{"action":"update","data":[{"bids":[["100","0","0","0"],["98","4","0","1"]],"asks":[],"ts":"1700000000001","prevSeqId":7,"seqId":8}]}`,
		}, func(m *model.StreamMessage) bool {
			v, ok := m.Data.(model.OrderBook)
			return ok && v.Sequence == 8 && len(v.Bids) == 2 && v.Bids[0].Price == 99 && v.Asks[0].Price == 101
		}},
		{model.ChannelFundingRate, "funding-rate", "/ws/v5/public", 0,
			[]string{`{"data":[{"fundingRate":"0.0001","fundingTime":"1700000000000","ts":"1699999999999"}]}`},
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.FundingRate)
				return ok && v.Rate == .0001 && v.FundingTime == fixtureTime
			}},
	} {
		t.Run(string(tc.channel), func(t *testing.T) {
			a := newMock(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					t.Errorf("path = %s, want %s", r.URL.Path, tc.path)
				}
				upgrader := websocket.Upgrader{}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(time.Second))
				var request struct {
					Op   string
					Args []struct{ Channel, InstID string }
				}
				if err := conn.ReadJSON(&request); err != nil || request.Op != "subscribe" || len(request.Args) != 1 ||
					request.Args[0].Channel != tc.wire || request.Args[0].InstID != "BTC-USDT-SWAP" {
					t.Errorf("subscription = %+v, %v", request, err)
					return
				}
				for _, frame := range append([]string{`{"event":"notice","code":"64010","msg":"WebSocket port 8443 will be retired soon."}`, `{"event":"subscribe"}`, "pong"}, tc.frames...) {
					if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
						t.Error(err)
						return
					}
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var events []string
			var data []*model.StreamMessage
			err := a.StreamWS(ctx, exchange.WSSubscription{Market: model.MarketPerp, Channel: tc.channel, Symbol: "BTC-USDT", Interval: "1h", Depth: tc.depth}, func(m *model.StreamMessage) {
				events = append(events, m.Type)
				if m.Type == model.StreamTypeData {
					data = append(data, m)
					if len(data) == len(tc.frames) {
						cancel()
					}
				}
			})
			if !errors.Is(err, context.Canceled) || len(events) != len(tc.frames)+2 || events[0] != "ack" || events[1] != "pong" ||
				len(data) != len(tc.frames) || !tc.verify(data[len(data)-1]) {
				t.Fatalf("events = %v, data = %+v, err = %v", events, data, err)
			}
		})
	}
}

func TestBookRejectsSequenceGap(t *testing.T) {
	state := bookState{}
	value := model.OrderBook{Sequence: 10}
	if err := state.apply("snapshot", nil, &value); err != nil {
		t.Fatal(err)
	}
	previous := exchange.Integer(11)
	value.Sequence = 12
	if err := state.apply("update", &previous, &value); err == nil {
		t.Fatal("sequence gap accepted")
	}
}
