package veranta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/gorilla/websocket"
)

// Order event names published on the per-trader Pusher channel.
const (
	OrderEventPickedUp = "OrderPickedUpForExecution"
	OrderEventFilled   = "OrderFilled"
	OrderEventCanceled = "OrderCanceled"
	// OrderEventFlashblock is deprecated and never emitted since Base's Denim upgrade; do not wait for it.
	OrderEventFlashblock = "ExecutionConfirmedInFlashblock"
)

// ErrNoPusherKey is returned when the network has no Pusher app key (mainnet by default).
var ErrNoPusherKey = errors.New("veranta: no Pusher key configured for this network; use WithPusher(key, cluster)")

// OrderEvent is a per-trader execution event. The payload schema is not documented anywhere public, so Data is
// the raw JSON (Pusher double-encodes it as a string; that layer is already removed).
type OrderEvent struct {
	Event   string
	Channel string
	Data    json.RawMessage
}

// WithPusher sets the Pusher app key and cluster used by StreamOrderEvents.
func WithPusher(key, cluster string) Option {
	return func(c *Client) { c.net.PusherKey, c.net.PusherCluster = key, cluster }
}

func pusherURL(n Network) (string, error) {
	if n.PusherKey == "" {
		return "", ErrNoPusherKey
	}
	base := n.PusherURL
	if base == "" {
		cl := n.PusherCluster
		if cl == "" {
			cl = "us2"
		}
		base = "wss://ws-" + cl + ".pusher.com"
	}
	q := url.Values{"protocol": {"7"}, "client": {"veranta-go"}, "version": {"0.1"}}
	return strings.TrimRight(base, "/") + "/app/" + n.PusherKey + "?" + q.Encode(), nil
}

// StreamOrderEvents streams your own execution events (picked up / filled / canceled) from Veranta's public Pusher
// channel `events-{trader}` and blocks until ctx is cancelled, reconnecting with backoff.
//
// Channels are case-sensitive and the docs don't say which casing the operator publishes under, so this subscribes
// to both the checksummed and the lowercase address. Use it for limit/TP/SL fills and as a cross-check;
// market orders already report their full lifecycle on the batched-market SSE stream.
func (c *Client) StreamOrderEvents(ctx context.Context, trader common.Address, handler func(OrderEvent), opts ...StreamOption) error {
	wsURL, err := pusherURL(c.net)
	if err != nil {
		return err
	}
	cfg := newStreamConfig(opts)
	channels := []string{"events-" + trader.Hex()}
	if lc := "events-" + strings.ToLower(trader.Hex()); lc != channels[0] {
		channels = append(channels, lc)
	}
	return runReconnecting(ctx, &cfg, func() error { return c.pusherOnce(ctx, wsURL, channels, handler, &cfg) })
}

func (c *Client) pusherOnce(ctx context.Context, wsURL string, channels []string, handler func(OrderEvent), cfg *streamConfig) error {
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 15 * time.Second
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("veranta: pusher dial: %w", err)
	}
	defer conn.Close()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-stop:
		}
	}()

	readLimit := 150 * time.Second // replaced by activity_timeout + slack
	for {
		_ = conn.SetReadDeadline(time.Now().Add(readLimit))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var msg struct {
			Event   string          `json:"event"`
			Channel string          `json:"channel"`
			Data    json.RawMessage `json:"data"`
		}
		if json.Unmarshal(raw, &msg) != nil {
			continue
		}
		switch {
		case msg.Event == "pusher:connection_established":
			var d struct {
				ActivityTimeout int `json:"activity_timeout"`
			}
			if inner, ok := unwrapPusherData(msg.Data); ok && json.Unmarshal(inner, &d) == nil && d.ActivityTimeout > 0 {
				readLimit = time.Duration(d.ActivityTimeout)*time.Second + 30*time.Second
			}
			for _, ch := range channels {
				sub, _ := json.Marshal(map[string]any{"event": "pusher:subscribe", "data": map[string]string{"channel": ch}})
				if err := conn.WriteMessage(websocket.TextMessage, sub); err != nil {
					return err
				}
			}
			if cfg.onConnect != nil {
				cfg.onConnect()
			}
		case msg.Event == "pusher:ping":
			if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"event":"pusher:pong","data":{}}`)); err != nil {
				return err
			}
		case msg.Event == "pusher:error":
			return fmt.Errorf("veranta: pusher error: %s", msg.Data)
		case strings.HasPrefix(msg.Event, "pusher"):
			// pusher_internal:subscription_succeeded etc.
		default:
			data, _ := unwrapPusherData(msg.Data)
			handler(OrderEvent{Event: msg.Event, Channel: msg.Channel, Data: data})
		}
	}
}

// unwrapPusherData removes Pusher's JSON-in-a-string encoding. Non-JSON strings are returned re-quoted so the
// result is always valid JSON.
func unwrapPusherData(d json.RawMessage) (json.RawMessage, bool) {
	if len(d) == 0 {
		return json.RawMessage(`{}`), false
	}
	var s string
	if json.Unmarshal(d, &s) == nil {
		if json.Valid([]byte(s)) {
			return json.RawMessage(s), true
		}
		return d, true
	}
	return d, true
}
