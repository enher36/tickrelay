package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/enher36/tickrelay/internal/exchange"
	"github.com/enher36/tickrelay/internal/model"
)

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func (s *Server) respond(w http.ResponseWriter, r *http.Request, status int, message string, data any,
	ex model.Exchange, market model.MarketType, cached bool) {
	info, _ := r.Context().Value(requestKey{}).(requestInfo)
	code := status
	if status == http.StatusOK {
		code = 0
	}
	writeJSON(w, status, model.APIResponse[any]{Code: code, Message: message, Data: data, Meta: model.APIMeta{
		Exchange: ex, Market: market, Cached: cached, LatencyMs: time.Since(info.start).Milliseconds(),
		ServerTime: time.Now().UnixMilli(), RequestID: info.id,
	}})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "time": time.Now().UnixMilli()})
}

func (s *Server) readiness(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) serveMetrics(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("format") == "json" {
		writeJSON(w, http.StatusOK, s.metrics.Snapshot())
		return
	}
	s.metrics.PrometheusHandler().ServeHTTP(w, r)
}

func (s *Server) pushStatus(w http.ResponseWriter, r *http.Request) {
	s.respond(w, r, http.StatusOK, "ok", s.push.Status(), "", "", false)
}

type marketRequest struct {
	name   model.Exchange
	market model.MarketType
	symbol string
	params url.Values
	bypass bool
}

func parseMarket(r *http.Request) (marketRequest, error) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return marketRequest{}, errors.New("invalid query string")
	}
	req := marketRequest{name: model.Exchange(params.Get("exchange")), market: model.MarketType(params.Get("market")),
		params: params, bypass: params.Get("nocache") == "true"}
	if req.name == "" {
		return req, errors.New("exchange is required")
	}
	if req.market == "" {
		req.market = model.MarketSpot
		if r.URL.Path == "/api/v1/market/funding-rate" {
			req.market = model.MarketPerp
		}
	}
	if req.market != model.MarketSpot && req.market != model.MarketPerp {
		return req, errors.New("market must be spot or perp")
	}
	_, _, req.symbol, err = model.NormalizeSymbol(params.Get("symbol"))
	return req, err
}

func queryNumber(q url.Values, key string, bits int) (int64, error) {
	raw := q.Get(key)
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(raw, 10, bits)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a nonnegative integer", key)
	}
	return n, nil
}

func (s *Server) ticker(w http.ResponseWriter, r *http.Request) {
	req, err := parseMarket(r)
	if err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	q := exchange.TickerQuery{Market: req.market, Symbol: req.symbol}
	if req.name == "all" {
		s.allTickers(w, r, req, q)
		return
	}
	s.marketLookup(w, r, req, q, s.cfg.Cache.TickerTTLMs, func(a exchange.Adapter) (any, error) {
		return a.GetTicker(r.Context(), q)
	})
}

type aggregatedTickers struct {
	Results map[model.Exchange]*model.Ticker `json:"results"`
	Errors  map[model.Exchange]string        `json:"errors"`
}

func (s *Server) allTickers(w http.ResponseWriter, r *http.Request, req marketRequest, q exchange.TickerQuery) {
	adapters := s.adapters.All()
	if len(adapters) == 0 {
		s.marketResult(w, r, req, nil, false, http.StatusServiceUnavailable, errors.New("no exchanges available"))
		return
	}
	type result struct {
		name   model.Exchange
		data   *model.Ticker
		err    error
		cached bool
	}
	ch := make(chan result, len(adapters))
	for _, adapter := range adapters {
		go func() {
			out := result{name: adapter.Name()}
			defer func() {
				if reason := recover(); reason != nil {
					s.logger.ErrorContext(r.Context(), "ticker lookup panic", "exchange", out.name, "panic", reason)
					out.err = errors.New("upstream ticker failed")
				}
				ch <- out
			}()
			data, cached, err := s.lookup(out.name, q, req.bypass, s.cfg.Cache.TickerTTLMs, func() (any, error) {
				return adapter.GetTicker(r.Context(), q)
			})
			out.cached, out.err = cached, err
			if err == nil {
				out.data, _ = data.(*model.Ticker)
			}
		}()
	}
	data := aggregatedTickers{Results: make(map[model.Exchange]*model.Ticker), Errors: make(map[model.Exchange]string)}
	cached := true
	for range adapters {
		out := <-ch
		cached = cached && out.cached
		if out.err != nil {
			data.Errors[out.name] = failureMessage(out.err)
		} else {
			data.Results[out.name] = out.data
		}
	}
	s.marketResult(w, r, req, data, cached, http.StatusOK, nil)
}

func (s *Server) klines(w http.ResponseWriter, r *http.Request) {
	req, err := parseMarket(r)
	if err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	interval := req.params.Get("interval")
	if _, err := model.NormalizeInterval(req.name, req.market, interval); err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	limit, limitErr := queryNumber(req.params, "limit", 32)
	start, startErr := queryNumber(req.params, "start_time", 64)
	end, endErr := queryNumber(req.params, "end_time", 64)
	if err := errors.Join(limitErr, startErr, endErr, exchange.ValidateRange(start, end)); err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	q := exchange.KlineQuery{Market: req.market, Symbol: req.symbol, Interval: interval, Limit: int(limit), StartTime: start, EndTime: end}
	s.marketLookup(w, r, req, q, s.cfg.Cache.KlineTTLMs, func(a exchange.Adapter) (any, error) {
		return a.GetKlines(r.Context(), q)
	})
}

func (s *Server) orderBook(w http.ResponseWriter, r *http.Request) {
	req, err := parseMarket(r)
	if err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	depth, err := queryNumber(req.params, "depth", 32)
	if err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	q := exchange.OrderBookQuery{Market: req.market, Symbol: req.symbol, Depth: int(depth)}
	s.marketLookup(w, r, req, q, s.cfg.Cache.OrderBookTTLMs, func(a exchange.Adapter) (any, error) {
		return a.GetOrderBook(r.Context(), q)
	})
}

func (s *Server) fundingRate(w http.ResponseWriter, r *http.Request) {
	req, err := parseMarket(r)
	if err == nil && req.market != model.MarketPerp {
		err = errors.New("funding-rate requires the perp market")
	}
	history := req.params.Get("history")
	if err == nil && history != "" && history != "true" && history != "false" {
		err = errors.New("history must be true or false")
	}
	limit, limitErr := queryNumber(req.params, "limit", 32)
	if err = errors.Join(err, limitErr); err != nil {
		s.marketResult(w, r, req, nil, false, http.StatusBadRequest, err)
		return
	}
	q := exchange.FundingRateQuery{Market: req.market, Symbol: req.symbol, History: history == "true", Limit: int(limit)}
	s.marketLookup(w, r, req, q, s.cfg.Cache.FundingRateTTLMs, func(a exchange.Adapter) (any, error) {
		return a.GetFundingRate(r.Context(), q)
	})
}

func (s *Server) marketLookup(w http.ResponseWriter, r *http.Request, req marketRequest, q any, ttl int, fetch func(exchange.Adapter) (any, error)) {
	a, ok := s.adapters.Get(req.name)
	if !ok {
		s.marketResult(w, r, req, nil, false, http.StatusNotFound, errors.New("exchange unavailable"))
		return
	}
	data, cached, err := s.lookup(req.name, q, req.bypass, ttl, func() (any, error) { return fetch(a) })
	status := http.StatusOK
	if err != nil {
		var sizeErr *exchange.SizeError
		switch {
		case errors.As(err, &sizeErr):
			status = http.StatusBadRequest
		case errors.Is(err, context.DeadlineExceeded):
			status = http.StatusGatewayTimeout
		default:
			status = http.StatusBadGateway
		}
	}
	s.marketResult(w, r, req, data, cached, status, err)
}

func (s *Server) lookup(name model.Exchange, query any, bypass bool, ttl int, fetch func() (any, error)) (any, bool, error) {
	if bypass || !s.cfg.Cache.Enabled {
		data, err := fetch()
		return data, false, err
	}
	key := fmt.Sprintf("%s:%#v", name, query)
	data, hit := s.cache.Get(key)
	s.metrics.RecordCache(hit)
	if hit {
		return data, true, nil
	}
	data, err := fetch()
	if err == nil {
		s.cache.Set(key, data, time.Duration(ttl)*time.Millisecond)
	}
	return data, false, err
}

func (s *Server) marketResult(w http.ResponseWriter, r *http.Request, req marketRequest, data any, cached bool, status int, err error) {
	message := "ok"
	if err != nil {
		data = nil
		message = failureMessage(err)
		if status < 500 {
			message = err.Error()
		}
	}
	s.respond(w, r, status, message, data, req.name, req.market, cached)
}

func failureMessage(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "upstream request timed out"
	}
	return "upstream request failed"
}
