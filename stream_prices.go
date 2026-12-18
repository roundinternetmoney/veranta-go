package veranta

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PriceUpdate is one feed's tick from the Lazer price stream (lowest-latency prices).
// Price, BestBid and BestAsk are exact human-unit USD decimals, ready to use as OpenPrice / ExpectedPrice.
type PriceUpdate struct {
	FeedID         int // Pair.LazerFeed.FeedID
	Price          Dec
	BestBid        Dec // empty if absent
	BestAsk        Dec // empty if absent
	Exponent       int
	Timestamp      time.Time // stream timestamp (timestampUs)
	PublisherCount int
	MarketSession  string
	Raw            json.RawMessage
}

// Float returns Price as float64 (display only; keep using the Dec for orders).
func (u PriceUpdate) Float() float64 {
	f, _ := strconv.ParseFloat(string(u.Price), 64)
	return f
}

type lazerFeed struct {
	PriceFeedID    int             `json:"priceFeedId"`
	Price          json.RawMessage `json:"price"`
	BestBidPrice   json.RawMessage `json:"bestBidPrice"`
	BestAskPrice   json.RawMessage `json:"bestAskPrice"`
	PublisherCount int             `json:"publisherCount"`
	Exponent       int             `json:"exponent"`
	MarketSession  string          `json:"marketSession"`
}

// scaleExp turns a raw integer string and a power-of-ten exponent into an exact decimal string,
// e.g. ("212717450716", -8) -> "2127.17450716".
func scaleExp(raw json.RawMessage, exp int) (Dec, bool) {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if s == "" || s == "null" {
		return "", false
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return "", false
	}
	if exp >= 0 {
		return Dec(new(big.Int).Mul(v, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(exp)), nil)).String()), true
	}
	r := new(big.Rat).SetFrac(v, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-exp)), nil))
	out := r.FloatString(-exp)
	if strings.Contains(out, ".") {
		out = strings.TrimRight(strings.TrimRight(out, "0"), ".")
	}
	return Dec(out), true
}

// parsePriceEvent decodes a `price_update` SSE payload into per-feed updates.
func parsePriceEvent(data []byte) ([]PriceUpdate, error) {
	var env struct {
		TimestampUs json.RawMessage   `json:"timestampUs"`
		PriceFeeds  []json.RawMessage `json:"priceFeeds"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, err
	}
	var ts time.Time
	if us, err := strconv.ParseInt(strings.Trim(string(env.TimestampUs), `"`), 10, 64); err == nil {
		ts = time.UnixMicro(us)
	}
	out := make([]PriceUpdate, 0, len(env.PriceFeeds))
	for _, raw := range env.PriceFeeds {
		var f lazerFeed
		if err := json.Unmarshal(raw, &f); err != nil {
			continue
		}
		price, ok := scaleExp(f.Price, f.Exponent)
		if !ok {
			continue // market closed / no price
		}
		u := PriceUpdate{FeedID: f.PriceFeedID, Price: price, Exponent: f.Exponent, Timestamp: ts,
			PublisherCount: f.PublisherCount, MarketSession: f.MarketSession, Raw: raw}
		u.BestBid, _ = scaleExp(f.BestBidPrice, f.Exponent)
		u.BestAsk, _ = scaleExp(f.BestAskPrice, f.Exponent)
		out = append(out, u)
	}
	return out, nil
}

// StreamPrices streams Lazer prices for the given feed ids (Pair.LazerFeed.FeedID) over SSE and blocks until ctx
// is cancelled, reconnecting with backoff on errors or after 90s without a price update.
func (c *Client) StreamPrices(ctx context.Context, feedIDs []int, handler func(PriceUpdate), opts ...StreamOption) error {
	if len(feedIDs) == 0 {
		return fmt.Errorf("veranta: StreamPrices needs at least one feed id")
	}
	ids := make([]string, len(feedIDs))
	for i, id := range feedIDs {
		ids[i] = strconv.Itoa(id)
	}
	u := strings.TrimRight(c.net.FeedURL, "/") + "/v1/stream?" + url.Values{"price_feed_ids": {strings.Join(ids, ",")}}.Encode()
	sc := *c.http
	sc.Timeout = 0
	cfg := newStreamConfig(opts)
	return runReconnecting(ctx, &cfg, func() error {
		sctx, cancel := context.WithCancel(ctx)
		defer cancel()
		req, err := c.newRequest(sctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Accept", "text/event-stream")
		resp, err := sc.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("veranta: price stream HTTP %d", resp.StatusCode)
		}
		if cfg.onConnect != nil {
			cfg.onConnect()
		}
		idle := time.AfterFunc(90*time.Second, cancel)
		defer idle.Stop()
		return readSSE(resp.Body, func(ev Event) bool {
			if ev.Type != "price_update" {
				return true
			}
			idle.Reset(90 * time.Second)
			ups, err := parsePriceEvent(ev.Data)
			if err != nil {
				return true
			}
			for _, up := range ups {
				handler(up)
			}
			return true
		})
	})
}

// PriceCache keeps the latest tick per feed so order code can read a fresh reference price without waiting.
// Safe for concurrent use.
type PriceCache struct {
	mu sync.RWMutex
	m  map[int]PriceUpdate
}

func NewPriceCache() *PriceCache { return &PriceCache{m: map[int]PriceUpdate{}} }

// Handler returns a StreamPrices handler that records every tick (and forwards it to next, if non-nil).
func (p *PriceCache) Handler(next func(PriceUpdate)) func(PriceUpdate) {
	return func(u PriceUpdate) {
		p.mu.Lock()
		p.m[u.FeedID] = u
		p.mu.Unlock()
		if next != nil {
			next(u)
		}
	}
}

// Get returns the latest tick for a feed.
func (p *PriceCache) Get(feedID int) (PriceUpdate, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	u, ok := p.m[feedID]
	return u, ok
}

// Fresh returns the latest tick only if it is younger than maxAge — use this before signing, never trade off a
// stale price.
func (p *PriceCache) Fresh(feedID int, maxAge time.Duration) (PriceUpdate, bool) {
	u, ok := p.Get(feedID)
	if !ok || time.Since(u.Timestamp) > maxAge {
		return PriceUpdate{}, false
	}
	return u, true
}
