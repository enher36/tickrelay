package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/enher36/tickrelay/pkg/client"
	"github.com/gorilla/websocket"
)

func main() {
	secret := os.Getenv("B_WEBHOOK_HMAC_SECRET")
	if secret == "" {
		log.Fatal("B_WEBHOOK_HMAC_SECRET is required")
	}
	addr := os.Getenv("B_LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9090"
	}
	mux := http.NewServeMux()
	webhook := client.WebhookMiddleware(secret, 30*time.Second, http.HandlerFunc(receiveWebhook))
	mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 16<<20)
		webhook.ServeHTTP(w, r)
	})
	var reverse http.Handler = http.HandlerFunc(receiveWS)
	if wsSecret := os.Getenv("B_REVERSE_WS_HMAC_SECRET"); wsSecret != "" {
		reverse = client.WebhookMiddleware(wsSecret, 30*time.Second, reverse)
	}
	mux.Handle("GET /reverse-ws", reverse)
	srv := &http.Server{Addr: addr, Handler: mux, ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute}
	log.Printf("listening on %s", addr)
	log.Fatal(srv.ListenAndServe())
}

func receiveWebhook(w http.ResponseWriter, r *http.Request) {
	var batch client.WebhookBatch
	if err := json.NewDecoder(r.Body).Decode(&batch); err != nil || batch.Job == "" || batch.Count != len(batch.Items) {
		http.Error(w, "invalid batch", http.StatusBadRequest)
		return
	}
	log.Printf("webhook job=%s count=%d sent_at=%d", batch.Job, batch.Count, batch.SentAt)
	for _, message := range batch.Items {
		log.Printf("%s %s %s", message.Exchange, message.Channel, message.Symbol)
	}
	w.WriteHeader(http.StatusNoContent)
}

func receiveWS(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("reverse ws upgrade: %v", err)
		return
	}
	defer conn.Close()
	conn.SetReadLimit(16 << 20)
	refresh := func() error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) }
	handlePing := conn.PingHandler()
	conn.SetPingHandler(func(payload string) error {
		if err := refresh(); err != nil {
			return err
		}
		return handlePing(payload)
	})
	for {
		_ = refresh()
		var message client.StreamMessage
		if err := conn.ReadJSON(&message); err != nil {
			return
		}
		log.Printf("reverse ws %s %s %s", message.Exchange, message.Channel, message.Symbol)
	}
}
