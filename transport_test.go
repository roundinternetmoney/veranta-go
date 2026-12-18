package veranta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/gorilla/websocket"
)

func asErr[T error](err error, target *T) bool { return errors.As(err, target) }

func ecrecover(digest, sig []byte) (common.Address, error) {
	pub, err := crypto.SigToPub(digest, sig)
	if err != nil {
		return common.Address{}, err
	}
	return crypto.PubkeyToAddress(*pub), nil
}

func TestReadSSE(t *testing.T) {
	stream := ": keep-alive\n\n" +
		"event: MarketOrderAccepted\nid: 0\ndata: {\"trackingId\":\"abc\"}\n\n" +
		": ping\n" +
		"event: AttemptFailed\r\nid: 1\r\ndata: {\"attempt\":1,\"code\":\"NO_PRICE\",\"message\":\"x\",\"willRetry\":true}\r\n\r\n" +
		"event: Error\ndata: {\"status\":\"failed\",\"code\":\"STREAM_TIMEOUT\"}\n\n"
	var got []Event
	if err := readSSE(strings.NewReader(stream), func(e Event) bool { got = append(got, e); return true }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d events: %+v", len(got), got)
	}
	if got[0].Type != EventMarketOrderAccepted || got[0].Seq != 0 || got[1].Seq != 1 || got[2].Seq != -1 {
		t.Errorf("bad parse: %+v", got)
	}
	if got[2].Terminal() {
		t.Error("STREAM_TIMEOUT must not be terminal")
	}
	af, err := DecodeEvent[AttemptFailed](got[1])
	if err != nil || af.Code != CodeNoPrice || !af.WillRetry {
		t.Errorf("attempt failed decode: %+v %v", af, err)
	}
}

func TestEventTerminal(t *testing.T) {
	for typ, want := range map[string]bool{
		EventMarketOrderAccepted: false, EventMarketOrderInitiated: false, EventAttemptFailed: false,
		EventMarketOrderExecuted: true, EventPositionSizeIncreased: true, EventMarketOrderCanceled: true, "Whatever": false,
	} {
		if got := (Event{Type: typ}).Terminal(); got != want {
			t.Errorf("%s terminal=%v want %v", typ, got, want)
		}
	}
	if !(Event{Type: EventError, Data: json.RawMessage(`{"code":"WrongSl"}`)}).Terminal() {
		t.Error("real Error must be terminal")
	}
}

// fakeBatched serves SSE for /market/execute-batched and status for /tracking-id/{id}/status.
func fakeBatched(t *testing.T, sse string, status string) *Client {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/batched-market/market/execute-batched", func(w http.ResponseWriter, r *http.Request) {
		var req ExecuteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ERC712.UserIntent == "" {
			http.Error(w, `{"message":"bad","error":"Bad Request","statusCode":400}`, 400)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, sse)
	})
	mux.HandleFunc("/batched-market/tracking-id/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, status)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	n := Mainnet
	n.BatchedMarketURL = srv.URL + "/batched-market"
	return NewClient(n)
}

func execReq() ExecuteRequest {
	var r ExecuteRequest
	r.OrderType = MarketOpen
	r.ERC712.UserIntent, r.ERC712.UserSignature = "0x01", "0x02"
	return r
}

const fillJSON = `{"orderId":7,"open":true,"price":"21074319518000","positionSizeUSDC":"1000000000","percentProfit":"0","usdcSentToTrader":"0","isPnl":false,"coinExposure":"5000000000","isCoinExposureFixed":true,"t":{"trader":"0x000000000000000000000000000000000000dEaD","pairIndex":"0","index":"0","initialPosToken":"100000000","positionSizeUSDC":"100000000","openPrice":"21074319518000","buy":true,"leverage":"100000000000","tp":"0","sl":"0","timestamp":1700000000},"transactionHash":"0xabc"}`

func TestSubmitAndWaitHappyPath(t *testing.T) {
	sse := "event: MarketOrderAccepted\nid: 0\ndata: {\"trackingId\":\"trk-1\"}\n\n" +
		"event: MarketOrderInitiated\nid: 1\ndata: {\"orderId\":7,\"trader\":\"0x000000000000000000000000000000000000dEaD\",\"pairIndex\":0,\"open\":true,\"isBuy\":true,\"isPnl\":false,\"transactionHash\":\"0xabc\"}\n\n" +
		"event: MarketOrderExecuted\nid: 2\ndata: " + fillJSON + "\n\n"
	c := fakeBatched(t, sse, `{"events":[]}`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	x, err := c.BatchedMarket().Submit(ctx, execReq())
	if err != nil {
		t.Fatal(err)
	}
	if x.TrackingID != "trk-1" {
		t.Fatalf("trackingId %q", x.TrackingID)
	}
	out, err := x.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fill, err := out.Executed()
	if err != nil {
		t.Fatal(err)
	}
	if fill.Price.String() != "21074319518000" || fill.OrderID.String() != "7" || fill.T.Timestamp.String() != "1700000000" || !fill.T.Buy {
		t.Errorf("bad fill: %+v", fill)
	}
}

func TestWaitFallsBackToStatusAfterStreamDrop(t *testing.T) {
	// stream ends after Initiated (no terminal) — Wait must poll status from the last seq.
	sse := "event: MarketOrderAccepted\nid: 0\ndata: {\"trackingId\":\"trk-2\"}\n\n" +
		"event: MarketOrderInitiated\nid: 1\ndata: {\"orderId\":7}\n\n"
	status := `{"events":[{"seq":2,"type":"MarketOrderCanceled","payload":{"orderId":7,"trader":"0x000000000000000000000000000000000000dEaD","pairIndex":"0","transactionHash":"0xdead"},"at":1}]}`
	c := fakeBatched(t, sse, status)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	x, err := c.BatchedMarket().Submit(ctx, execReq())
	if err != nil {
		t.Fatal(err)
	}
	out, err := x.Wait(ctx)
	var ce *OrderCanceledError
	if !asErr(err, &ce) {
		t.Fatalf("want OrderCanceledError, got %v", err)
	}
	if out.Terminal.Type != EventMarketOrderCanceled || ce.Canceled.TransactionHash != "0xdead" {
		t.Errorf("bad outcome %+v / %+v", out.Terminal, ce)
	}
}

func TestSubmitBadRequestIsAPIError(t *testing.T) {
	c := fakeBatched(t, "", "")
	_, err := c.BatchedMarket().Submit(context.Background(), ExecuteRequest{})
	var ae *APIError
	if !asErr(err, &ae) || ae.Status != 400 || ae.Message != "bad" {
		t.Fatalf("want 400 APIError, got %#v", err)
	}
}

func TestSubmitImmediateErrorEvent(t *testing.T) {
	sse := "event: Error\nid: 0\ndata: {\"status\":\"failed\",\"code\":\"ENQUEUE_FAILED\",\"message\":\"q\",\"trackingId\":\"t\"}\n\n"
	c := fakeBatched(t, sse, "")
	_, err := c.BatchedMarket().Submit(context.Background(), execReq())
	var oe *OrderError
	if !asErr(err, &oe) || oe.Code != CodeEnqueueFailed {
		t.Fatalf("got %v", err)
	}
}

func TestStatusUnknownTracking404(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
		fmt.Fprint(w, `{"message":"No request found for trackingId=x","error":"Not Found","statusCode":404}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	n := Mainnet
	n.BatchedMarketURL = srv.URL
	_, err := NewClient(n).BatchedMarket().Status(context.Background(), "x", -1)
	var ae *APIError
	if !asErr(err, &ae) || ae.Status != 404 || ae.Code != "Not Found" {
		t.Fatalf("got %#v", err)
	}
}

func TestGETRetriesOn503ButPOSTDoesNot(t *testing.T) {
	var mu sync.Mutex
	calls := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls[r.Method]++
		n := calls[r.Method]
		mu.Unlock()
		if r.Method == "GET" && n >= 2 {
			fmt.Fprint(w, `{"ok":true,"data":{"chainId":8453}}`)
			return
		}
		w.WriteHeader(503)
	}))
	defer srv.Close()
	n := Mainnet
	n.TxBuilderURL = srv.URL
	c := NewClient(n)
	m, err := c.Meta(context.Background())
	if err != nil || m.ChainID != 8453 {
		t.Fatalf("meta: %v %+v", err, m)
	}
	if _, err := c.BuildIntent(context.Background(), KindOpen, map[string]any{}); err == nil {
		t.Fatal("expected POST error")
	}
	if calls["POST"] != 1 {
		t.Errorf("POST was attempted %d times", calls["POST"])
	}
}

func TestEnvelopeError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		fmt.Fprint(w, `{"ok":false,"error":{"code":"BAD_REQUEST","message":"nope","details":{"x":1}}}`)
	}))
	defer srv.Close()
	n := Mainnet
	n.TxBuilderURL = srv.URL
	_, err := NewClient(n).Pairs(context.Background())
	var ae *APIError
	if !asErr(err, &ae) || ae.Code != "BAD_REQUEST" || string(ae.Details) != `{"x":1}` {
		t.Fatalf("got %#v", err)
	}
}

func TestMergeDiff(t *testing.T) {
	state := map[string]any{"totalOi": 1.0, "pairInfos": map[string]any{"1": map[string]any{"pairOI": 5.0, "fundingRate": map[string]any{"long": 1.0, "short": 2.0}, "arr": []any{1.0, 2.0}}}}
	var diff map[string]any
	_ = json.Unmarshal([]byte(`{"totalOi":2,"pairInfos":{"1":{"fundingRate":{"long":9},"arr":[3]},"2":{"pairOI":1}}}`), &diff)
	MergeDiff(state, diff)
	b, _ := json.Marshal(state)
	want := `{"pairInfos":{"1":{"arr":[3],"fundingRate":{"long":9,"short":2},"pairOI":5},"2":{"pairOI":1}},"totalOi":2}`
	if string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
}

func TestParseSocketEvent(t *testing.T) {
	name, p, ok := parseSocketEvent(`["RES:DATA",{"a":1}]`)
	if !ok || name != "RES:DATA" || p.(map[string]any)["a"] != 1.0 {
		t.Errorf("%v %v %v", name, p, ok)
	}
	name, _, ok = parseSocketEvent(`/ns,12["x"]`)
	if !ok || name != "x" {
		t.Errorf("namespaced/ack parse failed: %v %v", name, ok)
	}
	if _, _, ok := parseSocketEvent(`garbage`); ok {
		t.Error("garbage accepted")
	}
}

// Full Engine.IO v4 / Socket.IO handshake against a fake server, incl. ping/pong, snapshot-after-join,
// diff merge, and reconnect (re-snapshot).
func TestStreamPairDataProtocol(t *testing.T) {
	var snapshots int
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/trading", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		snapshots++
		n := snapshots
		mu.Unlock()
		fmt.Fprintf(w, `{"dataVersion":3,"totalOi":%d,"pairInfos":{"1":{"pairOI":10}}}`, n)
	})
	up := websocket.Upgrader{}
	conns := 0
	mux.HandleFunc("/socket.io/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("EIO") != "4" || r.URL.Query().Get("transport") != "websocket" {
			http.Error(w, "bad query", 400)
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		mu.Lock()
		conns++
		n := conns
		mu.Unlock()
		_ = c.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"s","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}`))
		_, m, _ := c.ReadMessage()
		if string(m) != "40" {
			t.Errorf("expected 40 namespace connect, got %q", m)
			return
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`40{"sid":"n"}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`2`)) // ping
		_, m, _ = c.ReadMessage()
		if string(m) != "3" {
			t.Errorf("expected pong 3, got %q", m)
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`42["RES:DATA",{"pairInfos":{"1":{"pairOI":11}}}]`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`42["OTHER",{"x":1}]`))
		if n == 1 {
			return // drop the connection to force a reconnect
		}
		time.Sleep(2 * time.Second)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	n := Mainnet
	n.DataURL = srv.URL
	n.DataSocketURL = srv.URL
	n.DataSocketPath = "/socket.io"
	c := NewClient(n)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	type seen struct {
		snap  bool
		oi    float64
		total float64
	}
	var got []seen
	done := make(chan struct{})
	go func() {
		_ = c.StreamPairData(ctx, func(u PairUpdate) {
			pi := u.State["pairInfos"].(map[string]any)["1"].(map[string]any)
			got = append(got, seen{u.Snapshot, pi["pairOI"].(float64), u.State["totalOi"].(float64)})
			if len(got) == 4 {
				cancel()
			}
		}, WithStreamBackoff(50*time.Millisecond, 100*time.Millisecond))
		close(done)
	}()
	<-done
	want := []seen{{true, 10, 1}, {false, 11, 1}, {true, 10, 2}, {false, 11, 2}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestSocketURL(t *testing.T) {
	u, err := socketURL(Mainnet)
	if err != nil || u != "wss://data.veranta.xyz/socket.io/?EIO=4&transport=websocket" {
		t.Errorf("got %s %v", u, err)
	}
}
