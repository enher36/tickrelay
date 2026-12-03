package exchange

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestRunWSCancelsPendingHandshake(t *testing.T) {
	requested := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requested)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	c := testClient(t, "", nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errs := make(chan error, 1)
	go func() {
		errs <- c.RunWS(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil, false, func([]byte) error {
			return errors.New("unexpected frame")
		})
	}()
	select {
	case <-requested:
	case <-time.After(3 * time.Second):
		t.Fatal("websocket handshake never reached the server")
	}
	cancel()
	select {
	case err := <-errs:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled handshake returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("websocket handshake kept waiting after cancellation")
	}
}

func TestTextHeartbeat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		kind, msg, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage || string(msg) != "ping" {
			t.Errorf("heartbeat = %d %q, %v", kind, msg, err)
			return
		}
		if err := conn.WriteMessage(websocket.TextMessage, []byte("pong")); err != nil {
			t.Error(err)
		}
		// Leave the socket open until the client stops its heartbeat.
		for err == nil {
			_, _, err = conn.ReadMessage()
		}
	}))
	defer server.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	done, exited := make(chan struct{}), make(chan struct{})
	failed := make(chan error, 1)
	go func() {
		defer close(exited)
		textHeartbeat(conn, 5*time.Millisecond, done, failed)
	}()
	defer func() {
		close(done)
		<-exited
	}()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	kind, msg, err := conn.ReadMessage()
	if err != nil || kind != websocket.TextMessage || string(msg) != "pong" {
		t.Fatalf("response = %d %q, %v", kind, msg, err)
	}
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
}
