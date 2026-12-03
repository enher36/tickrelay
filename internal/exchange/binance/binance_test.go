package binance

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
	cfg := defaults.Exchanges.Binance
	cfg.SpotBaseURL, cfg.FuturesBaseURL = server.URL, server.URL
	ws := "ws" + strings.TrimPrefix(server.URL, "http")
	cfg.SpotWSURL, cfg.FuturesWSURL = ws+"/ws", ws+"/market/ws"
	client, err := exchange.NewHTTPClient(defaults.Outbound, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return New(cfg, client)
}

func TestREST(t *testing.T) {
	a := newMock(t, func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		if r.Method != "GET" || params.Get("symbol") != "BTCUSDT" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		switch r.URL.Path {
		case "/api/v3/ticker/24hr":
			fmt.Fprint(w, `{"symbol":"BTCUSDT","lastPrice":"110","bidPrice":"109","bidQty":"2","askPrice":"111","askQty":"3","openPrice":"100","highPrice":"120","lowPrice":"90","volume":"15","quoteVolume":"1550","priceChangePercent":"10.00","closeTime":1700000000000}`)
		case "/fapi/v1/ticker/24hr":
			fmt.Fprint(w, `{"symbol":"BTCUSDT","lastPrice":"110","openPrice":"100","volume":"15","quoteVolume":"1550","priceChangePercent":"10.00","closeTime":1700000000000}`)
		case "/api/v3/klines", "/fapi/v1/klines":
			if params.Get("interval") != "1m" || params.Get("limit") != "2" || params.Get("startTime") != "1700000000000" {
				t.Errorf("kline params = %v", params)
			}
			fmt.Fprint(w, `[[1700000000000,"100","120","90","110","2",1700000059999,"214",12,"0.1","10","0"]]`)
		case "/api/v3/depth", "/fapi/v1/depth":
			want := "2"
			if strings.HasPrefix(r.URL.Path, "/fapi") {
				want = "5"
			}
			if params.Get("limit") != want {
				t.Errorf("depth params = %v, want limit %s", params, want)
			}
			fmt.Fprint(w, `{"lastUpdateId":9007199254740993,"E":1700000000001,"T":1700000000000,"bids":[["109","3"],["108","4"],["107","1"]],"asks":[["111","2"]]}`)
		case "/fapi/v1/premiumIndex":
			fmt.Fprint(w, `{"symbol":"BTCUSDT","markPrice":"111","indexPrice":"110","lastFundingRate":"0.0002","nextFundingTime":1700028800000,"time":1700000000000}`)
		case "/fapi/v1/fundingRate":
			if params.Get("limit") != "2" || params.Get("endTime") != "1700000000000" {
				t.Errorf("funding history params = %v", params)
			}
			fmt.Fprint(w, `[{"symbol":"BTCUSDT","fundingRate":"0.0001","fundingTime":1700000000000,"markPrice":"109"}]`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	ctx := context.Background()
	for _, m := range []model.MarketType{model.MarketSpot, model.MarketPerp} {
		ticker, err := a.GetTicker(ctx, exchange.TickerQuery{Market: m, Symbol: "BTC-USDT"})
		if err != nil || ticker.Last != 110 || ticker.Timestamp != fixtureTime || ticker.ChangePct24h != 10 ||
			ticker.QuoteVolume24h != 1550 || (m == model.MarketSpot && ticker.AskSize != 3) {
			t.Fatalf("%s ticker = %+v, %v", m, ticker, err)
		}
		candles, err := a.GetKlines(ctx, exchange.KlineQuery{
			Market: m, Symbol: "BTCUSDT", Interval: "1m", Limit: 2, StartTime: fixtureTime,
		})
		if err != nil || len(candles) != 1 || !candles[0].Closed || candles[0].QuoteVolume != 214 || candles[0].CloseTime != 1700000059999 {
			t.Fatalf("%s candles = %+v, %v", m, candles, err)
		}
		book, err := a.GetOrderBook(ctx, exchange.OrderBookQuery{Market: m, Symbol: "BTCUSDT", Depth: 2})
		if err != nil || len(book.Bids) != 2 || book.Sequence != 9007199254740993 || book.Timestamp != fixtureTime || book.Asks[0].Size != 2 {
			t.Fatalf("%s book = %+v, %v", m, book, err)
		}
	}
	current, err := a.GetFundingRate(ctx, exchange.FundingRateQuery{Market: model.MarketPerp, Symbol: "BTCUSDT"})
	if err != nil || len(current) != 1 || current[0].Rate != .0002 || current[0].IndexPrice != 110 || current[0].NextFundingTime != 1700028800000 {
		t.Fatalf("current funding = %+v, %v", current, err)
	}
	history, err := a.GetFundingRate(ctx, exchange.FundingRateQuery{
		Market: model.MarketPerp, Symbol: "BTCUSDT", Limit: 2, EndTime: fixtureTime,
	})
	if err != nil || len(history) != 1 || history[0].Rate != .0001 || history[0].FundingTime != fixtureTime || history[0].MarkPrice != 109 {
		t.Fatalf("funding history = %+v, %v", history, err)
	}
}

func TestWebSocket(t *testing.T) {
	for _, tc := range []struct {
		market              model.MarketType
		channel             model.Channel
		path, stream, frame string
		depth               int
		verify              func(*model.StreamMessage) bool
	}{
		{model.MarketSpot, model.ChannelTicker, "/ws", "btcusdt@ticker",
			`{"e":"24hrTicker","E":1700000000000,"s":"BTCUSDT","p":"10","P":"10","c":"110","Q":"0.4","b":"109","B":"2","a":"111","A":"3","o":"100","h":"120","l":"90","v":"20","q":"2200","O":1699913600000,"C":1700000000000}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.Ticker)
				return ok && v.Last == 110 && v.Open24h == 100 && v.AskSize == 3 && v.Timestamp == fixtureTime
			}},
		{model.MarketPerp, model.ChannelKline, "/market/ws", "btcusdt@kline_1m",
			`{"e":"kline","E":1700000059999,"s":"BTCUSDT","k":{"t":1700000000000,"T":1700000059999,"i":"1m","o":"100","c":"110","h":"120","l":"90","v":"20","q":"2200","x":true,"V":"10","Q":"1100"}}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.Kline)
				return ok && v.Volume == 20 && v.QuoteVolume == 2200 && v.Closed && v.OpenTime == fixtureTime
			}},
		{model.MarketSpot, model.ChannelOrderBook, "/ws", "btcusdt@depth5@100ms",
			`{"lastUpdateId":12,"bids":[["109","2"],["108","3"]],"asks":[["111","3"]]}`, 1,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.OrderBook)
				return ok && v.Sequence == 12 && len(v.Bids) == 1 && v.Bids[0].Price == 109
			}},
		{model.MarketPerp, model.ChannelOrderBook, "/public/ws", "btcusdt@depth20@100ms",
			`{"e":"depthUpdate","E":1700000000001,"T":1700000000000,"s":"BTCUSDT","U":10,"u":12,"pu":9,"b":[["109","2"]],"a":[["111","3"]]}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.OrderBook)
				return ok && v.Sequence == 12 && v.Timestamp == fixtureTime && v.Asks[0].Size == 3
			}},
		{model.MarketPerp, model.ChannelFundingRate, "/market/ws", "btcusdt@markPrice@1s",
			`{"e":"markPriceUpdate","E":1700000000000,"s":"BTCUSDT","p":"110","i":"111","P":"149","r":"0.0002","T":1700028800000}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.FundingRate)
				return ok && v.MarkPrice == 110 && v.IndexPrice == 111 && v.Rate == .0002 && v.NextFundingTime == 1700028800000
			}},
	} {
		t.Run(string(tc.market)+"/"+string(tc.channel), func(t *testing.T) {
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
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				var request struct {
					Method string
					Params []string
					ID     int
				}
				if err := conn.ReadJSON(&request); err != nil || request.Method != "SUBSCRIBE" || request.ID != 1 ||
					len(request.Params) != 1 || request.Params[0] != tc.stream {
					t.Errorf("subscription = %+v, %v", request, err)
					return
				}
				conn.SetPongHandler(func(payload string) error {
					if payload != "binance-heartbeat" {
						return fmt.Errorf("unexpected pong %q", payload)
					}
					return conn.WriteMessage(websocket.TextMessage, []byte(tc.frame))
				})
				if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"result":null,"id":1}`)); err != nil {
					t.Error(err)
					return
				}
				if err := conn.WriteControl(websocket.PingMessage, []byte("binance-heartbeat"), time.Now().Add(time.Second)); err != nil {
					t.Error(err)
					return
				}
				_, _, _ = conn.ReadMessage()
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var ack bool
			var data *model.StreamMessage
			err := a.StreamWS(ctx, exchange.WSSubscription{
				Market: tc.market, Channel: tc.channel, Symbol: "BTC-USDT", Interval: "1m", Depth: tc.depth,
			}, func(m *model.StreamMessage) {
				if m.Type == model.StreamTypeAck {
					ack = true
				}
				if m.Type == model.StreamTypeData {
					data = m
					cancel()
				}
			})
			if !errors.Is(err, context.Canceled) || !ack || data == nil || data.Symbol != "BTC-USDT" || !tc.verify(data) {
				t.Fatalf("ack = %v, data = %+v, error = %v", ack, data, err)
			}
		})
	}
}
