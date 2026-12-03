package bitget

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
	cfg := defaults.Exchanges.Bitget
	cfg.SpotBaseURL, cfg.FuturesBaseURL = server.URL, server.URL
	cfg.SpotWSURL = "ws" + strings.TrimPrefix(server.URL, "http") + "/v2/ws/public"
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
		mix := strings.HasPrefix(r.URL.Path, "/api/v2/mix/")
		if r.Method != "GET" || (q.Get("symbol") != "BTCUSDT" && q.Get("symbol") != "BTCUSDC") ||
			(mix && q.Get("productType") != "USDT-FUTURES") || (!mix && q.Has("productType")) {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		var data string
		switch r.URL.Path {
		case "/api/v2/spot/market/tickers":
			data = `[{"symbol":"BTCUSDT","open":"100","high24h":"120","low24h":"90","lastPr":"110","quoteVolume":"1650","baseVolume":"15","ts":"1700000000000","bidPr":"109","askPr":"111","bidSz":"2","askSz":"3","change24h":"0.10"}]`
		case "/api/v2/mix/market/ticker":
			data = `[{"symbol":"BTCUSDT","open24h":"100","high24h":"120","low24h":"90","lastPr":"110","quoteVolume":"1650","baseVolume":"15","ts":"1700000000000","bidPr":"109","askPr":"111","bidSz":"2","askSz":"3","change24h":"0.10"}]`
		case "/api/v2/spot/market/candles":
			if q.Get("granularity") != "1day" || q.Get("symbol") != "BTCUSDC" || q.Get("limit") != "2" {
				t.Errorf("spot candles params = %v", q)
			}
			data = `[["1700000000000","91","120","89","110","12","1311","1322"]]`
		case "/api/v2/mix/market/candles":
			if q.Get("granularity") != "1D" || q.Get("symbol") != "BTCUSDT" || q.Get("limit") != "2" {
				t.Errorf("mix candles params = %v", q)
			}
			data = `[["1700000000000","91","120","89","110","12","1322"]]`
		case "/api/v2/spot/market/orderbook":
			if q.Get("limit") != "2" {
				t.Errorf("spot book params = %v", q)
			}
			data = `{"bids":[["109","2"],["108","3"]],"asks":[["111","4"]],"ts":"1700000000000"}`
		case "/api/v2/mix/market/merge-depth":
			if q.Get("limit") != "5" || q.Get("precision") != "scale0" {
				t.Errorf("mix book params = %v", q)
			}
			data = `{"bids":[[109,2],[108,3],[107,4]],"asks":[[111,4]],"ts":"1700000000000","scale":"0.1","precision":"scale0"}`
		case "/api/v2/mix/market/current-fund-rate":
			data = `[{"symbol":"BTCUSDT","fundingRate":"0.0001","fundingRateInterval":"8","nextUpdate":"1700028800000"}]`
		case "/api/v2/mix/market/history-fund-rate":
			if q.Get("pageNo") != "1" || q.Get("pageSize") != "2" {
				t.Errorf("funding history params = %v", q)
			}
			data = `[{"symbol":"BTCUSDT","fundingRate":"0.0002","fundingTime":"1700000000000"},{"symbol":"BTCUSDT","fundingRate":"0.0003","fundingTime":"1699971200000"}]`
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		fmt.Fprintf(w, `{"code":"00000","msg":"success","requestTime":1700000000000,"data":%s}`, data)
	})
	ctx := context.Background()
	for _, m := range []model.MarketType{model.MarketSpot, model.MarketPerp} {
		ticker, err := a.GetTicker(ctx, exchange.TickerQuery{Market: m, Symbol: "BTC-USDT"})
		if err != nil || ticker.Last != 110 || ticker.Open24h != 100 || ticker.ChangePct24h != 10 || ticker.Timestamp != fixtureTime {
			t.Fatalf("%s ticker = %+v, %v", m, ticker, err)
		}
		symbol := "BTC-USDT"
		if m == model.MarketSpot {
			symbol = "BTC-USDC"
		}
		candles, err := a.GetKlines(ctx, exchange.KlineQuery{Market: m, Symbol: symbol, Interval: "1d", Limit: 2})
		if err != nil || len(candles) != 1 || !candles[0].Closed || candles[0].Volume != 12 || candles[0].QuoteVolume != 1322 {
			t.Fatalf("%s candles = %+v, %v", m, candles, err)
		}
		book, err := a.GetOrderBook(ctx, exchange.OrderBookQuery{Market: m, Symbol: "BTCUSDT", Depth: 2})
		if err != nil || len(book.Bids) != 2 || book.Timestamp != fixtureTime || book.Asks[0].Size != 4 {
			t.Fatalf("%s book = %+v, %v", m, book, err)
		}
	}
	current, err := a.GetFundingRate(ctx, exchange.FundingRateQuery{Market: model.MarketPerp, Symbol: "BTCUSDT"})
	if err != nil || len(current) != 1 || current[0].Rate != .0001 || current[0].NextFundingTime != 1700028800000 {
		t.Fatalf("current funding = %+v, %v", current, err)
	}
	history, err := a.GetFundingRate(ctx, exchange.FundingRateQuery{Market: model.MarketPerp, Symbol: "BTCUSDT", Limit: 2})
	if err != nil || len(history) != 2 || history[1].Rate != .0002 || history[1].FundingTime != fixtureTime || history[0].Rate != .0003 {
		t.Fatalf("funding history = %+v, %v", history, err)
	}
}

func TestFundingHistoryWithEndTimeUsesNextPage(t *testing.T) {
	a := newMock(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":"00000","data":[`)
		switch r.URL.Query().Get("pageNo") {
		case "1":
			for i := range 100 {
				if i > 0 {
					fmt.Fprint(w, ",")
				}
				fmt.Fprintf(w, `{"fundingRate":"0.01","fundingTime":"%d"}`, int64(fixtureTime)+int64(i)+1)
			}
		case "2":
			fmt.Fprint(w, `{"fundingRate":"0.0001","fundingTime":"1700000000000"}`)
		default:
			t.Error("unexpected funding page")
		}
		fmt.Fprint(w, `]}`)
	})
	history, err := a.GetFundingRate(context.Background(), exchange.FundingRateQuery{
		Market: model.MarketPerp, Symbol: "BTCUSDT", EndTime: fixtureTime, Limit: 1,
	})
	if err != nil || len(history) != 1 || history[0].FundingTime != fixtureTime || history[0].Rate != .0001 {
		t.Fatalf("funding history = %+v, %v", history, err)
	}
}

func TestWebSocket(t *testing.T) {
	for _, tc := range []struct {
		market                  model.MarketType
		channel                 model.Channel
		wire, instrument, frame string
		depth                   int
		verify                  func(*model.StreamMessage) bool
	}{
		{model.MarketSpot, model.ChannelTicker, "ticker", "SPOT",
			`{"action":"snapshot","data":[{"lastPr":"110","open24h":"100","bidPr":"109","askPr":"111","change24h":"0.10"}],"ts":1700000000000}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.Ticker)
				return ok && v.Last == 110 && v.Bid == 109 && v.ChangePct24h == 10 && v.Timestamp == fixtureTime
			}},
		{model.MarketSpot, model.ChannelKline, "candle1H", "SPOT",
			`{"action":"snapshot","data":[["1700000000000","100","120","90","110","3","325","330"]],"ts":1700003600000}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.Kline)
				return ok && v.Closed && v.QuoteVolume == 330 && v.OpenTime == fixtureTime && v.Interval == "1h"
			}},
		{model.MarketPerp, model.ChannelOrderBook, "books15", "USDT-FUTURES",
			`{"action":"snapshot","data":[{"bids":[["109","2"]],"asks":[["111","4"]],"ts":"1700000000000","seq":9007199254740993}],"ts":1700000000001}`, 10,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.OrderBook)
				return ok && v.Sequence == 9007199254740993 && v.Asks[0].Size == 4 && v.Timestamp == fixtureTime
			}},
		{model.MarketPerp, model.ChannelFundingRate, "ticker", "USDT-FUTURES",
			`{"action":"snapshot","data":[{"fundingRate":"0.0001","markPrice":"110","indexPrice":"111","nextFundingTime":"1700028800000","ts":"1700000000000"}],"ts":1700000000001}`, 0,
			func(m *model.StreamMessage) bool {
				v, ok := m.Data.(model.FundingRate)
				return ok && v.Rate == .0001 && v.MarkPrice == 110 && v.IndexPrice == 111 && v.NextFundingTime == 1700028800000
			}},
	} {
		t.Run(string(tc.channel), func(t *testing.T) {
			a := newMock(t, func(w http.ResponseWriter, r *http.Request) {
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
					Args []struct{ InstType, Channel, InstID string }
				}
				if err := conn.ReadJSON(&request); err != nil || request.Op != "subscribe" || len(request.Args) != 1 ||
					request.Args[0].InstType != tc.instrument || request.Args[0].Channel != tc.wire || request.Args[0].InstID != "BTCUSDT" {
					t.Errorf("subscription = %+v, %v", request, err)
					return
				}
				for _, frame := range []string{`{"event":"subscribe"}`, "pong", tc.frame} {
					if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
						t.Error(err)
						return
					}
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var events []string
			var data *model.StreamMessage
			err := a.StreamWS(ctx, exchange.WSSubscription{
				Market: tc.market, Channel: tc.channel, Symbol: "BTC-USDT", Interval: "1h", Depth: tc.depth,
			}, func(m *model.StreamMessage) {
				events = append(events, m.Type)
				if m.Type == model.StreamTypeData {
					data = m
					cancel()
				}
			})
			if !errors.Is(err, context.Canceled) || strings.Join(events, ",") != "ack,pong,data" ||
				data == nil || data.Symbol != "BTC-USDT" || !tc.verify(data) {
				t.Fatalf("events = %v, data = %+v, err = %v", events, data, err)
			}
		})
	}
}
