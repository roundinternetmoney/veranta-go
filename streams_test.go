package veranta

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/gorilla/websocket"
)

// Real payload captured from https://feed-v3.veranta.xyz/v1/stream?price_feed_ids=1,2
const lazerSample = `{"timestampUs":"1794223262846000","priceFeeds":[{"priceFeedId":2,"price":"212717450716","bestBidPrice":"212715441575","bestAskPrice":"212717639107","publisherCount":25,"exponent":-8,"confidence":211706024,"marketSession":"regular","feedUpdateTimestamp":1794223262600000},{"priceFeedId":1,"price":"7462204018497","bestBidPrice":"7462203519126","bestAskPrice":"7462204517868","publisherCount":27,"exponent":-8,"confidence":6405981503,"marketSession":"regular","feedUpdateTimestamp":1794223262600000},{"priceFeedId":9,"exponent":-8,"marketSession":"closed"}]}`

func TestParsePriceEvent(t *testing.T) {
	ups, err := parsePriceEvent([]byte(lazerSample))
	if err != nil {
		t.Fatal(err)
	}
	if len(ups) != 2 { // the feed without a price is skipped
		t.Fatalf("got %d updates", len(ups))
	}
	eth := ups[0]
	if eth.FeedID != 2 || eth.Price != "2127.17450716" || eth.BestBid != "2127.15441575" || eth.BestAsk != "2127.17639107" {
		t.Errorf("bad eth tick: %+v", eth)
	}
	if ups[1].Price != "74622.04018497" {
		t.Errorf("bad btc price %s", ups[1].Price)
	}
	if eth.Timestamp.UnixMicro() != 1794223262846000 || eth.PublisherCount != 25 || eth.MarketSession != "regular" {
		t.Errorf("bad metadata: %+v", eth)
	}
	// the Dec must be directly usable by the builder: exact, no float rounding
	if v, err := eth.Price.Scale(10); err != nil || v.String() != "21271745071600" {
		t.Errorf("scale: %v %v", v, err)
	}
}

func TestScaleExp(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		exp  int
		want Dec
	}{
		{"100", -2, "1"}, {"150", -2, "1.5"}, {"5", -8, "0.00000005"}, {"7", 2, "700"}, {`"42"`, 0, "42"}, {"0", -8, "0"},
	} {
		got, ok := scaleExp([]byte(tc.raw), tc.exp)
		if !ok || got != tc.want {
			t.Errorf("scaleExp(%s,%d)=%q,%v want %q", tc.raw, tc.exp, got, ok, tc.want)
		}
	}
	if _, ok := scaleExp([]byte("null"), -8); ok {
		t.Error("null accepted")
	}
}

func TestStreamPricesSSEAndCache(t *testing.T) {
	var gotQuery, gotAccept string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery, gotAccept = r.URL.RawQuery, r.Header.Get("Accept")
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "\n: hello\n\nevent: other\ndata: {}\n\nevent: price_update\ndata: "+lazerSample+"\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()
	n := Mainnet
	n.FeedURL = srv.URL
	c := NewClient(n)
	cache := NewPriceCache()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	count := 0
	err := c.StreamPrices(ctx, []int{1, 2}, cache.Handler(func(PriceUpdate) {
		if count++; count == 2 {
			cancel()
		}
	}), WithStreamBackoff(10*time.Millisecond, 20*time.Millisecond))
	if err != context.Canceled {
		t.Fatalf("err %v", err)
	}
	if gotQuery != "price_feed_ids=1%2C2" || gotAccept != "text/event-stream" {
		t.Errorf("request: %q %q", gotQuery, gotAccept)
	}
	if u, ok := cache.Get(2); !ok || u.Price != "2127.17450716" {
		t.Errorf("cache: %+v %v", u, ok)
	}
	if _, ok := cache.Fresh(2, time.Second); ok {
		t.Error("a 2026 tick must be stale")
	}
	if err := c.StreamPrices(ctx, nil, nil); err == nil {
		t.Error("empty feed list accepted")
	}
}

func TestUnwrapPusherData(t *testing.T) {
	d, _ := unwrapPusherData([]byte(`"{\"orderId\":7}"`))
	if string(d) != `{"orderId":7}` {
		t.Errorf("got %s", d)
	}
	d, _ = unwrapPusherData([]byte(`"plain text"`))
	if string(d) != `"plain text"` {
		t.Errorf("got %s", d)
	}
	d, _ = unwrapPusherData([]byte(`{"a":1}`))
	if string(d) != `{"a":1}` {
		t.Errorf("got %s", d)
	}
}

func TestPusherURL(t *testing.T) {
	u, err := pusherURL(Testnet)
	want := "wss://ws-mt1.pusher.com/app/f86bc7e9919fc938694a?client=veranta-go&protocol=7&version=0.1"
	if err != nil || u != want {
		t.Errorf("got %s %v", u, err)
	}
	if _, err := pusherURL(Mainnet); err != ErrNoPusherKey {
		t.Errorf("mainnet must require a key, got %v", err)
	}
	n := Mainnet
	n.PusherKey = "k"
	if u, _ := pusherURL(n); !strings.HasPrefix(u, "wss://ws-us2.pusher.com/app/k?") {
		t.Errorf("default cluster: %s", u)
	}
}

func TestStreamOrderEventsProtocol(t *testing.T) {
	trader := common.HexToAddress("0xAbCdEf0000000000000000000000000000000001")
	var mu sync.Mutex
	var subs []string
	var ponged bool
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/app/testkey") || r.URL.Query().Get("protocol") != "7" {
			http.Error(w, "bad", 400)
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"event":"pusher:connection_established","data":"{\"socket_id\":\"1.2\",\"activity_timeout\":120}"}`))
		for i := 0; i < 2; i++ { // checksummed + lowercase channel
			_, m, err := c.ReadMessage()
			if err != nil {
				return
			}
			mu.Lock()
			subs = append(subs, string(m))
			mu.Unlock()
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"event":"pusher_internal:subscription_succeeded","channel":"x","data":"{}"}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"event":"pusher:ping","data":"{}"}`))
		_, m, _ := c.ReadMessage()
		mu.Lock()
		ponged = strings.Contains(string(m), "pusher:pong")
		mu.Unlock()
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"event":"OrderFilled","channel":"events-`+trader.Hex()+`","data":"{\"orderId\":42}"}`))
		time.Sleep(time.Second)
	}))
	defer srv.Close()

	n := Mainnet
	n.PusherKey, n.PusherURL = "testkey", "ws"+strings.TrimPrefix(srv.URL, "http")
	c := NewClient(n)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got OrderEvent
	_ = c.StreamOrderEvents(ctx, trader, func(e OrderEvent) { got = e; cancel() })

	mu.Lock()
	defer mu.Unlock()
	if len(subs) != 2 || !strings.Contains(subs[0], "events-"+trader.Hex()) || !strings.Contains(subs[1], "events-"+strings.ToLower(trader.Hex())) {
		t.Errorf("subscriptions: %v", subs)
	}
	if !ponged {
		t.Error("no pong")
	}
	if got.Event != OrderEventFilled || string(got.Data) != `{"orderId":42}` {
		t.Errorf("event: %+v", got)
	}
}

func TestStreamOrderEventsNoKey(t *testing.T) {
	if err := NewClient(Mainnet).StreamOrderEvents(context.Background(), common.Address{}, nil); err != ErrNoPusherKey {
		t.Errorf("got %v", err)
	}
}
