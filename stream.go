package veranta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// PairUpdate is delivered by StreamPairData.
type PairUpdate struct {
	// Snapshot is true for the initial (re)bootstrap delivered after every (re)connect; Diff is nil then.
	Snapshot bool
	// Diff is the raw RES:DATA payload: only the changed keys, nested. Arrays are replaced wholesale.
	Diff map[string]interface{}
	// State is the full pair tree after merging (same shape as GET /v2/trading: pairInfos, groupInfo, totalOi, …).
	// It is mutated in place by later updates: read it inside the callback or deep-copy what you keep.
	State map[string]interface{}
}

// StreamOption customises StreamPairData.
type StreamOption func(*streamConfig)

type streamConfig struct {
	minBackoff, maxBackoff time.Duration
	onConnect              func()
	onDisconnect           func(error)
}

// WithStreamBackoff sets the reconnect backoff range (default 1s … 30s, doubling).
func WithStreamBackoff(min, max time.Duration) StreamOption {
	return func(c *streamConfig) { c.minBackoff, c.maxBackoff = min, max }
}

// WithStreamCallbacks registers connection lifecycle callbacks (either may be nil).
func WithStreamCallbacks(onConnect func(), onDisconnect func(error)) StreamOption {
	return func(c *streamConfig) { c.onConnect, c.onDisconnect = onConnect, onDisconnect }
}

// StreamPairData streams live pair-catalog diffs (funding, open interest, spreads, market hours, ...) and blocks
// until ctx is cancelled, reconnecting with backoff on any failure.
//
// The server never sends a snapshot on connect and never replays missed diffs, so on every connect (including
// reconnects) this fetches GET /v2/trading and then deep-merges each RES:DATA diff into it, exactly as the docs
// prescribe. Handler calls are sequential on one goroutine.
func (c *Client) StreamPairData(ctx context.Context, handler func(PairUpdate), opts ...StreamOption) error {
	cfg := newStreamConfig(opts)
	return runReconnecting(ctx, &cfg, func() error { return c.pairStreamOnce(ctx, handler, &cfg) })
}

func newStreamConfig(opts []StreamOption) streamConfig {
	cfg := streamConfig{minBackoff: time.Second, maxBackoff: 30 * time.Second}
	for _, o := range opts {
		o(&cfg)
	}
	return cfg
}

// runReconnecting calls once() until ctx ends, sleeping with exponential backoff between attempts.
func runReconnecting(ctx context.Context, cfg *streamConfig, once func() error) error {
	backoff := cfg.minBackoff
	for {
		start := time.Now()
		err := once()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if cfg.onDisconnect != nil {
			cfg.onDisconnect(err)
		}
		if time.Since(start) > 2*cfg.maxBackoff { // was healthy for a while: reset
			backoff = cfg.minBackoff
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > cfg.maxBackoff {
			backoff = cfg.maxBackoff
		}
	}
}

func socketURL(n Network) (string, error) {
	u, err := url.Parse(n.DataSocketURL)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	// The origin must be the URL and the Engine.IO path separate: putting "/data" in the URL would make
	// Socket.IO treat it as a namespace and miss the broadcast.
	u.Path = n.DataSocketPath
	if u.Path == "" {
		u.Path = "/socket.io"
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/"
	q := url.Values{"EIO": {"4"}, "transport": {"websocket"}}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (c *Client) pairStreamOnce(ctx context.Context, handler func(PairUpdate), cfg *streamConfig) error {
	su, err := socketURL(c.net)
	if err != nil {
		return err
	}
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 15 * time.Second
	conn, _, err := dialer.DialContext(ctx, su, map[string][]string{"User-Agent": {c.ua}})
	if err != nil {
		return fmt.Errorf("veranta: socket.io dial: %w", err)
	}
	defer conn.Close()
	// unblock reads when ctx is cancelled
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-stop:
		}
	}()

	var (
		state     map[string]interface{}
		connected bool
		readLimit = 60 * time.Second // replaced by pingInterval+pingTimeout from the open packet
	)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(readLimit))
		mt, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		if mt != websocket.TextMessage || len(msg) == 0 {
			continue // binary attachments are not used by RES:DATA
		}
		pkt := string(msg)
		switch pkt[0] {
		case '0': // Engine.IO open: {"sid","upgrades","pingInterval","pingTimeout","maxPayload"}
			var open struct {
				PingInterval int `json:"pingInterval"`
				PingTimeout  int `json:"pingTimeout"`
			}
			if json.Unmarshal(msg[1:], &open) == nil && open.PingInterval > 0 {
				readLimit = time.Duration(open.PingInterval+open.PingTimeout)*time.Millisecond + 5*time.Second
			}
			if err := conn.WriteMessage(websocket.TextMessage, []byte("40")); err != nil { // join default namespace
				return err
			}
		case '2': // Engine.IO ping -> pong
			if err := conn.WriteMessage(websocket.TextMessage, []byte("3")); err != nil {
				return err
			}
		case '1': // Engine.IO close
			return errors.New("veranta: server closed the engine.io session")
		case '4': // Engine.IO message => Socket.IO packet
			if len(pkt) < 2 {
				continue
			}
			switch pkt[1] {
			case '0': // CONNECT: namespace joined. Bootstrap AFTER joining so no diff can be missed.
				if connected {
					continue
				}
				connected = true
				if cfg.onConnect != nil {
					cfg.onConnect()
				}
				bctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				snap, err := c.Trading(bctx)
				cancel()
				if err != nil {
					return fmt.Errorf("veranta: snapshot after connect: %w", err)
				}
				state = snap
				handler(PairUpdate{Snapshot: true, State: state})
			case '1': // DISCONNECT
				return errors.New("veranta: server disconnected the namespace")
			case '4': // CONNECT_ERROR
				return fmt.Errorf("veranta: socket.io connect error: %s", pkt[2:])
			case '2': // EVENT: 42["RES:DATA",{...}]
				if state == nil {
					continue
				}
				name, payload, ok := parseSocketEvent(pkt[2:])
				if !ok || name != "RES:DATA" {
					continue
				}
				diff, ok := payload.(map[string]interface{})
				if !ok {
					continue
				}
				MergeDiff(state, diff)
				handler(PairUpdate{Diff: diff, State: state})
			}
		}
	}
}

// parseSocketEvent parses the body of a Socket.IO EVENT packet (after the leading "2"), tolerating an optional
// namespace prefix ("/ns,") and ack id digits.
func parseSocketEvent(s string) (name string, payload interface{}, ok bool) {
	if strings.HasPrefix(s, "/") {
		if i := strings.IndexByte(s, ','); i >= 0 {
			s = s[i+1:]
		}
	}
	if i := strings.IndexByte(s, '['); i > 0 {
		s = s[i:] // skip ack id
	}
	var arr []json.RawMessage
	if json.Unmarshal([]byte(s), &arr) != nil || len(arr) == 0 {
		return "", nil, false
	}
	if json.Unmarshal(arr[0], &name) != nil {
		return "", nil, false
	}
	if len(arr) > 1 {
		if json.Unmarshal(arr[1], &payload) != nil {
			return "", nil, false
		}
	}
	return name, payload, true
}

// MergeDiff deep-merges a RES:DATA diff into dst: nested objects merge key by key; scalars and arrays overwrite.
func MergeDiff(dst, diff map[string]interface{}) {
	for k, v := range diff {
		if dm, ok := v.(map[string]interface{}); ok {
			if cur, ok := dst[k].(map[string]interface{}); ok {
				MergeDiff(cur, dm)
				continue
			}
		}
		dst[k] = v
	}
}
