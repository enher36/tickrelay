package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/enher36/tickrelay/pkg/client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	base := os.Getenv("TICKRELAY_BASE_URL")
	if base == "" {
		base = "http://127.0.0.1:8080"
	}
	secret := os.Getenv("TICKRELAY_HMAC_SECRET")
	c, err := client.New(client.Options{
		BaseURL: base, APIKey: os.Getenv("TICKRELAY_API_KEY"), HMACSecret: secret, UseHMAC: secret != "",
	})
	if err != nil {
		return err
	}
	market := client.MarketQuery{Exchange: "binance", Market: "spot", Symbol: "BTC-USDT"}
	ticker, err := c.GetTicker(ctx, market)
	if err != nil {
		return err
	}
	fmt.Printf("ticker %s = %g (cached=%t)\n", ticker.Data.Symbol, ticker.Data.Last, ticker.Meta.Cached)

	all, err := c.GetAllTickers(ctx, market)
	if err != nil {
		return err
	}
	for name, ticker := range all.Data.Results {
		fmt.Printf("%s %s = %g\n", name, ticker.Symbol, ticker.Last)
	}
	for name, message := range all.Data.Errors {
		log.Printf("%s: %s", name, message)
	}

	klines, err := c.GetKlines(ctx, market, client.KlineOptions{Interval: "1m", Limit: 3})
	if err != nil {
		return err
	}
	fmt.Printf("%d candles\n", len(klines.Data))

	book, err := c.GetOrderBook(ctx, market, 5)
	if err != nil {
		return err
	}
	fmt.Printf("%d bids and %d asks\n", len(book.Data.Bids), len(book.Data.Asks))

	perp := market
	perp.Market = "perp"
	funding, err := c.GetFundingRate(ctx, perp, client.FundingRateOptions{})
	if err != nil {
		return err
	}
	for _, rate := range funding.Data {
		fmt.Printf("funding %s = %g\n", rate.Symbol, rate.Rate)
	}

	resp, err := c.ProxyRequest(ctx, http.MethodGet, "binance", "spot", "/api/v3/time", "", nil, nil)
	if err != nil {
		return err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return err
	}
	fmt.Printf("proxy %s %s\n", resp.Status, body)

	return c.Stream(ctx, []client.Subscription{{Exchange: "binance", Market: "spot", Channel: "ticker", Symbol: "BTC-USDT"}},
		func(message *client.StreamMessage) error {
			switch message.Type {
			case "data":
				var ticker client.Ticker
				if err := json.Unmarshal(message.Data, &ticker); err != nil {
					return err
				}
				fmt.Printf("stream %s = %g\n", ticker.Symbol, ticker.Last)
			case "error":
				log.Printf("stream %s: %s", message.Symbol, message.Error)
			}
			return nil
		})
}
