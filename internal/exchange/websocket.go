package exchange

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/enher36/tickrelay/internal/model"
	"github.com/gorilla/websocket"
)

const (
	wsTextReadTimeout    = 65 * time.Second
	wsControlReadTimeout = 4 * time.Minute
	wsPingEvery          = 20 * time.Second
	wsWriteTimeout       = 5 * time.Second
)

// RunWS keeps a single upstream connection alive and closes it on cancellation.
// Applications with text heartbeats can recognize the pong in onFrame.
func (c *HTTPClient) RunWS(ctx context.Context, endpoint string, subscribe any, textPing bool, onFrame func([]byte) error) error {
	dialer := c.ws
	connect := dialer.NetDialContext
	var stop func() bool
	dialer.NetDialContext = func(handshakeCtx context.Context, network, address string) (net.Conn, error) {
		socket, err := connect(handshakeCtx, network, address)
		if err != nil {
			return nil, err
		}
		stop = context.AfterFunc(ctx, func() { _ = socket.Close() })
		return socket, nil
	}
	conn, resp, err := dialer.DialContext(ctx, endpoint, nil)
	if stop != nil {
		defer stop()
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if resp != nil {
			_ = resp.Body.Close()
			return fmt.Errorf("websocket handshake (HTTP %d %s): %w", resp.StatusCode, http.StatusText(resp.StatusCode), err)
		}
		return fmt.Errorf("websocket handshake: %w", err)
	}
	defer conn.Close()
	conn.SetReadLimit(8 << 20)
	readTimeout := wsControlReadTimeout // Binance USD-M control pings can be three minutes apart.
	if textPing {
		readTimeout = wsTextReadTimeout
	}
	refresh := func() error { return conn.SetReadDeadline(time.Now().Add(readTimeout)) }
	handlePing := conn.PingHandler()
	conn.SetPingHandler(func(payload string) error {
		if err := refresh(); err != nil {
			return err
		}
		return handlePing(payload)
	})
	conn.SetPongHandler(func(string) error { return refresh() })
	if err := refresh(); err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout)); err != nil {
		return err
	}
	if err := conn.WriteJSON(subscribe); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("write websocket subscription: %w", err)
	}
	keepaliveErr := make(chan error, 1)
	if textPing {
		done := make(chan struct{})
		defer close(done)
		go textHeartbeat(conn, wsPingEvery, done, keepaliveErr)
	}
	for {
		_, frame, err := conn.ReadMessage()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			select {
			case err = <-keepaliveErr:
			default:
			}
			return fmt.Errorf("read websocket: %w", err)
		}
		if err := refresh(); err != nil {
			return err
		}
		if err := onFrame(frame); err != nil {
			return err
		}
	}
}

func textHeartbeat(conn *websocket.Conn, interval time.Duration, done <-chan struct{}, failed chan<- error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			err := conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
			if err == nil {
				err = conn.WriteMessage(websocket.TextMessage, []byte("ping"))
			}
			if err != nil {
				failed <- fmt.Errorf("write websocket heartbeat: %w", err)
				_ = conn.Close()
				return
			}
		}
	}
}

// StreamEmitter fills the common stream metadata on each callback.
func StreamEmitter(ex model.Exchange, sub WSSubscription, symbol string, onMessage func(*model.StreamMessage)) func(string, int64, any, string) {
	return func(kind string, timestamp int64, data any, message string) {
		onMessage(&model.StreamMessage{
			Type: kind, Exchange: ex, Market: sub.Market, Channel: sub.Channel,
			Symbol: symbol, Data: data, Timestamp: TimestampOrNow(timestamp), Error: message,
		})
	}
}
