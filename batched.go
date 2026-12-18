package veranta

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// ExecuteRequest is the body of POST /market/execute-batched.
type ExecuteRequest struct {
	OrderType AggregatorOrderType `json:"orderType"`
	ERC712    struct {
		UserIntent    string `json:"userIntent"`    // 0x abi.encode(struct)
		UserSignature string `json:"userSignature"` // 0x r||s||v (65 bytes, v 27/28)
	} `json:"erc712"`
	// EIP7702 is an optional pre-signed type-4 transaction, relayed as-is. Leave nil on the fast path:
	// if the deployment runs in EIP-7702 mode, requests without it start returning 400 — and the reverse.
	EIP7702 json.RawMessage `json:"eip7702,omitempty"`
}

// BatchedMarket is the client for the batched-market service (market open/close/increase execution).
type BatchedMarket struct {
	c      *Client
	stream *http.Client // no overall timeout: SSE lives up to 60s (EIP-712 mode) / 180s (EIP-7702 mode)
}

// BatchedMarket returns the batched-market client.
func (c *Client) BatchedMarket() *BatchedMarket {
	sc := *c.http
	sc.Timeout = 0
	return &BatchedMarket{c: c, stream: &sc}
}

// Execution is a live submission. Read Events or call Wait (not both). Call Close when abandoning it early.
type Execution struct {
	TrackingID string

	b       *BatchedMarket
	events  chan Event
	cancel  context.CancelFunc
	lastSeq atomic.Int64
	err     atomic.Pointer[error]
}

// Events streams the lifecycle events (starting after MarketOrderAccepted) and is closed when the SSE
// connection ends — which is not necessarily a terminal state; see Event.Terminal and BatchedMarket.Wait.
func (x *Execution) Events() <-chan Event { return x.events }

// Close drops the SSE connection. The order itself is unaffected.
func (x *Execution) Close() { x.cancel() }

// StreamErr is the error that ended the SSE connection, if any (nil on a clean close).
func (x *Execution) StreamErr() error {
	if p := x.err.Load(); p != nil {
		return *p
	}
	return nil
}

// Submit POSTs a signed intent and returns as soon as the order is accepted (MarketOrderAccepted, seq 0), i.e.
// the "wait=False" fast path: you get the trackingId immediately and settle later via Execution.Wait,
// Execution.Events or BatchedMarket.Wait/Status.
//
// An error from Submit before acceptance (4xx/400) means nothing was queued, so the intent may be fixed and
// re-signed. NEVER re-POST an order that was accepted; to retry a failed order, sign a new intent (new nonce).
func (b *BatchedMarket) Submit(ctx context.Context, req ExecuteRequest) (*Execution, error) {
	sctx, cancel := context.WithCancel(ctx)
	u := strings.TrimRight(b.c.net.BatchedMarketURL, "/") + "/market/execute-batched"
	hreq, err := b.c.newRequest(sctx, http.MethodPost, u, req)
	if err != nil {
		cancel()
		return nil, err
	}
	hreq.Header.Set("Accept", "text/event-stream")
	resp, err := b.stream.Do(hreq)
	if err != nil {
		cancel()
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		defer cancel()
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, parseAPIError(resp.StatusCode, u, body)
	}

	x := &Execution{b: b, events: make(chan Event, 64), cancel: cancel}
	x.lastSeq.Store(-1)
	first := make(chan Event, 1)
	go func() {
		defer close(x.events)
		defer resp.Body.Close()
		gotFirst := false
		err := readSSE(resp.Body, func(ev Event) bool {
			if ev.Seq > x.lastSeq.Load() {
				x.lastSeq.Store(ev.Seq)
			}
			if !gotFirst {
				gotFirst = true
				first <- ev
				if ev.Type == EventMarketOrderAccepted {
					return true // consumed by Submit
				}
			}
			select {
			case x.events <- ev:
				return true
			case <-sctx.Done():
				return false
			}
		})
		if err != nil && sctx.Err() == nil {
			x.err.Store(&err)
		}
		if !gotFirst {
			close(first)
		}
	}()

	select {
	case ev, ok := <-first:
		if !ok {
			cancel()
			if e := x.StreamErr(); e != nil {
				return nil, fmt.Errorf("veranta: stream ended before the order was accepted: %w", e)
			}
			return nil, errors.New("veranta: stream ended before the order was accepted")
		}
		if ev.Type == EventMarketOrderAccepted {
			acc, err := DecodeEvent[OrderAccepted](ev)
			if err != nil {
				cancel()
				return nil, err
			}
			x.TrackingID = acc.TrackingID
			return x, nil
		}
		// An immediate terminal Error (e.g. ENQUEUE_FAILED) arrives instead of Accepted: surface it.
		cancel()
		if ev.Type == EventError {
			p, _ := DecodeEvent[ErrorPayload](ev)
			return nil, &OrderError{Code: p.Code, Message: p.Message, TrackingID: p.TrackingID}
		}
		return nil, fmt.Errorf("veranta: unexpected first event %q", ev.Type)
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	}
}

// Outcome is the settled result of an order.
type Outcome struct {
	TrackingID string
	Events     []Event // everything seen after acceptance, in order
	Terminal   Event
}

// Executed decodes the fill of a MarketOrderExecuted outcome (opens and closes).
func (o *Outcome) Executed() (*OrderExecuted, error) {
	if o.Terminal.Type != EventMarketOrderExecuted {
		return nil, fmt.Errorf("veranta: outcome is %s, not %s", o.Terminal.Type, EventMarketOrderExecuted)
	}
	v, err := DecodeEvent[OrderExecuted](o.Terminal)
	return &v, err
}

// Increased decodes the result of a PositionSizeIncreased outcome.
func (o *Outcome) Increased() (*PositionIncreased, error) {
	if o.Terminal.Type != EventPositionSizeIncreased {
		return nil, fmt.Errorf("veranta: outcome is %s, not %s", o.Terminal.Type, EventPositionSizeIncreased)
	}
	v, err := DecodeEvent[PositionIncreased](o.Terminal)
	return &v, err
}

func outcomeResult(id string, events []Event, term Event) (*Outcome, error) {
	o := &Outcome{TrackingID: id, Events: events, Terminal: term}
	switch term.Type {
	case EventError:
		p, _ := DecodeEvent[ErrorPayload](term)
		if p.TrackingID == "" {
			p.TrackingID = id
		}
		return o, &OrderError{Code: p.Code, Message: p.Message, TrackingID: p.TrackingID}
	case EventMarketOrderCanceled:
		p, _ := DecodeEvent[OrderCanceled](term)
		return o, &OrderCanceledError{TrackingID: id, Canceled: p}
	}
	return o, nil
}

// Wait consumes the event stream until a terminal event. If the connection ends first (60s/180s lifetime cap,
// STREAM_TIMEOUT, network drop) it transparently falls back to polling the status endpoint from the last seen
// seq, because a dropped stream is not a failed order.
//
// A fill returns (outcome, nil). A protocol-declined fill returns (outcome, *OrderCanceledError); a failure
// returns (outcome, *OrderError).
func (x *Execution) Wait(ctx context.Context) (*Outcome, error) {
	defer x.cancel()
	var seen []Event
loop:
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ev, ok := <-x.events:
			if !ok {
				break loop
			}
			seen = append(seen, ev)
			if ev.Terminal() {
				return outcomeResult(x.TrackingID, seen, ev)
			}
		}
	}
	o, err := x.b.wait(ctx, x.TrackingID, x.lastSeq.Load(), 0, seen)
	return o, err
}

// Status performs one non-blocking poll: persisted events with seq > afterSeq (pass -1 for the full history).
// An empty slice means accepted but nothing has happened yet. An unknown trackingId is an *APIError with
// Status 404.
func (b *BatchedMarket) Status(ctx context.Context, trackingID string, afterSeq int64) ([]Event, error) {
	q := url.Values{}
	if afterSeq >= 0 {
		q.Set("afterSeq", strconv.FormatInt(afterSeq, 10))
	}
	var out struct {
		Events []Event `json:"events"`
	}
	path := "/tracking-id/" + url.PathEscape(trackingID) + "/status"
	if err := b.c.do(ctx, http.MethodGet, b.c.net.BatchedMarketURL, path, q, nil, &out, false); err != nil {
		return nil, err
	}
	return out.Events, nil
}

// Wait polls Status every interval (default 1.5s; the docs suggest 1–2s) until a terminal event arrives or ctx ends.
func (b *BatchedMarket) Wait(ctx context.Context, trackingID string, interval time.Duration) (*Outcome, error) {
	return b.wait(ctx, trackingID, -1, interval, nil)
}

func (b *BatchedMarket) wait(ctx context.Context, id string, afterSeq int64, interval time.Duration, seen []Event) (*Outcome, error) {
	if interval <= 0 {
		interval = 1500 * time.Millisecond
	}
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.C:
		}
		evs, err := b.Status(ctx, id, afterSeq)
		if err != nil {
			var ae *APIError
			if errors.As(err, &ae) && !ae.Retryable() {
				return nil, err
			}
			// transient (already retried inside do): keep polling
		}
		for _, ev := range evs {
			if ev.Seq > afterSeq {
				afterSeq = ev.Seq
			}
			seen = append(seen, ev)
			if ev.Terminal() {
				return outcomeResult(id, seen, ev)
			}
		}
		t.Reset(interval)
	}
}

// ---- SSE parsing ----

// readSSE parses a text/event-stream, calling fn for each dispatched event until fn returns false, the
// stream ends (nil error on EOF) or reading fails. Comment lines (": keep-alive") are never surfaced.
func readSSE(r io.Reader, fn func(Event) bool) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var (
		typ  string
		id   = int64(-1)
		data []string
	)
	dispatch := func() bool {
		defer func() { typ, id, data = "", -1, nil }()
		if len(data) == 0 && typ == "" {
			return true
		}
		if typ == "" {
			typ = "message"
		}
		return fn(Event{Seq: id, Type: typ, Data: json.RawMessage(strings.Join(data, "\n"))})
	}
	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				if !dispatch() {
					return nil
				}
			case strings.HasPrefix(line, ":"):
				// keep-alive comment
			default:
				field, value, _ := strings.Cut(line, ":")
				value = strings.TrimPrefix(value, " ")
				switch field {
				case "event":
					typ = value
				case "id":
					if n, perr := strconv.ParseInt(value, 10, 64); perr == nil {
						id = n
					}
				case "data":
					data = append(data, value)
				}
			}
		}
		if err != nil {
			if err == io.EOF {
				if len(data) > 0 || typ != "" {
					dispatch()
				}
				return nil
			}
			return err
		}
	}
}
