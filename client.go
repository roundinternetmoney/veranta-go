package veranta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

// Client talks to the tx-builder and data REST APIs and hands out the batched-market and stream clients.
// It is safe for concurrent use.
type Client struct {
	net     Network
	http    *http.Client
	retries int
	ua      string
}

// Option customises a Client.
type Option func(*Client)

// WithHTTPClient replaces the default http.Client (15s timeout). Streaming calls use a copy with no timeout.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithRetries sets how many times idempotent GETs are retried on 429/502/503/504 and transport errors
// (default 2) with exponential backoff. POSTs are never retried: re-sending a signed intent is unsafe.
func WithRetries(n int) Option { return func(c *Client) { c.retries = n } }

// WithUserAgent overrides the User-Agent header.
func WithUserAgent(ua string) Option { return func(c *Client) { c.ua = ua } }

// defaultTransport is tuned for bursty order flow. Go's stock transport keeps only 2 idle connections per host,
// so a burst of parallel submissions would close the extras and re-pay DNS+TCP+TLS (~3 round trips) on the next
// burst. Keep many warm instead.
func defaultTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 256
	t.MaxIdleConnsPerHost = 64
	t.IdleConnTimeout = 5 * time.Minute
	t.ForceAttemptHTTP2 = true
	return t
}

// Warm opens (and keeps) connections to the tx-builder and batched-market hosts so the first real order does not
// pay DNS+TCP+TLS. Call it at startup and periodically (idle connections are dropped by servers/LBs) — e.g. every
// 30s. Errors are returned but harmless: a 404 from the status probe still means the connection is warm.
func (c *Client) Warm(ctx context.Context) error {
	var first error
	if _, err := c.Meta(ctx); err != nil {
		first = err
	}
	if _, err := c.BatchedMarket().Status(ctx, "warmup", -1); err != nil {
		var ae *APIError
		if !errors.As(err, &ae) || ae.Status != 404 { // 404 = reached the service
			if first == nil {
				first = err
			}
		}
	}
	return first
}

// NewClient creates a client for a network (Mainnet or Testnet).
func NewClient(n Network, opts ...Option) *Client {
	c := &Client{
		net:     n,
		http:    &http.Client{Timeout: 15 * time.Second, Transport: defaultTransport()},
		retries: 2,
		ua:      "veranta-go/0.1",
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// Network returns the network configuration in use.
func (c *Client) Network() Network { return c.net }

// APIError is returned for any non-2xx response or `{"ok":false}` envelope.
type APIError struct {
	Status  int
	Code    string // e.g. BAD_REQUEST; for batched-market, the HTTP reason phrase
	Message string
	Details json.RawMessage // e.g. {target, revertData, decodedError} on SIMULATION_FAILED
	URL     string
}

func (e *APIError) Error() string {
	s := fmt.Sprintf("veranta: %s %d", e.URL, e.Status)
	if e.Code != "" {
		s += " " + e.Code
	}
	if e.Message != "" {
		s += ": " + e.Message
	}
	return s
}

// Retryable reports whether a retry (with backoff) may help: 429 and 5xx gateway errors.
func (e *APIError) Retryable() bool {
	return e.Status == 429 || e.Status == 502 || e.Status == 503 || e.Status == 504
}

func parseAPIError(status int, rawURL string, body []byte) *APIError {
	e := &APIError{Status: status, URL: rawURL}
	var env struct {
		// tx-builder: {"ok":false,"error":{code,message,details}}
		// NestJS (batched-market): {"message":"..","error":"Bad Request","statusCode":400}
		Error   json.RawMessage `json:"error"`
		Message json.RawMessage `json:"message"`
	}
	if json.Unmarshal(body, &env) == nil {
		var obj struct {
			Code    string          `json:"code"`
			Message string          `json:"message"`
			Details json.RawMessage `json:"details"`
		}
		if len(env.Error) > 0 && json.Unmarshal(env.Error, &obj) == nil {
			e.Code, e.Message, e.Details = obj.Code, obj.Message, obj.Details
			return e
		}
		if len(env.Message) > 0 {
			var s string
			if json.Unmarshal(env.Message, &s) == nil {
				e.Message = s
			} else {
				e.Message = string(env.Message) // NestJS validation errors are string arrays
			}
			var reason string
			if json.Unmarshal(env.Error, &reason) == nil {
				e.Code = reason
			}
			return e
		}
	}
	e.Message = strings.TrimSpace(string(body))
	if len(e.Message) > 300 {
		e.Message = e.Message[:300] + "…"
	}
	return e
}

func (c *Client) newRequest(ctx context.Context, method, rawURL string, body any) (*http.Request, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", c.ua)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// do performs a JSON request. With envelope=true the tx-builder {ok,data,error} envelope is unwrapped.
func (c *Client) do(ctx context.Context, method, base, path string, q url.Values, body, out any, envelope bool) error {
	u := strings.TrimRight(base, "/") + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	attempts := 1
	if method == http.MethodGet {
		attempts += c.retries
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(300<<uint(i-1)) * time.Millisecond):
			}
		}
		req, err := c.newRequest(ctx, method, u, body)
		if err != nil {
			return err
		}
		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if rerr != nil {
			lastErr = rerr
			continue
		}
		if resp.StatusCode/100 != 2 {
			ae := parseAPIError(resp.StatusCode, u, data)
			if ae.Retryable() {
				lastErr = ae
				continue
			}
			return ae
		}
		if out == nil {
			return nil
		}
		if envelope {
			var env struct {
				OK    bool            `json:"ok"`
				Data  json.RawMessage `json:"data"`
				Error *struct {
					Code    string          `json:"code"`
					Message string          `json:"message"`
					Details json.RawMessage `json:"details"`
				} `json:"error"`
			}
			if err := json.Unmarshal(data, &env); err != nil {
				return fmt.Errorf("veranta: decoding %s: %w", u, err)
			}
			if !env.OK {
				ae := &APIError{Status: resp.StatusCode, URL: u}
				if env.Error != nil {
					ae.Code, ae.Message, ae.Details = env.Error.Code, env.Error.Message, env.Error.Details
				}
				return ae
			}
			data = env.Data
		}
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("veranta: decoding %s: %w", u, err)
		}
		return nil
	}
	return lastErr
}

// ---- tx-builder reads ----

// Meta is GET /v2/meta: chain id, contract addresses, EIP-712 domains, enums, units.
type Meta struct {
	ChainID   int64             `json:"chainId"`
	Addresses map[string]string `json:"addresses"`
	EIP712    struct {
		Trading         Domain `json:"trading"`
		Referral        Domain `json:"referral"`
		SignatureFormat string `json:"signatureFormat"`
	} `json:"eip712"`
	Enums    map[string]map[string]int `json:"enums"`
	Units    map[string]string         `json:"units"`
	Defaults struct {
		ExecutionFeeWei  string `json:"executionFeeWei"`
		IntentDeadlineMs int64  `json:"intentDeadlineMs"`
		SlippagePercent  string `json:"slippagePercent"`
	} `json:"defaults"`
	Glossary map[string]string `json:"glossary"`
}

// Meta fetches service metadata (bootstrap call).
func (c *Client) Meta(ctx context.Context) (*Meta, error) {
	var m Meta
	if err := c.do(ctx, http.MethodGet, c.net.TxBuilderURL, "/v2/meta", nil, nil, &m, true); err != nil {
		return nil, err
	}
	return &m, nil
}

// LocalIntents bootstraps an IntentBuilder from /v2/meta — one HTTP call, then every intent is built offline.
// It applies the server's default deadline and slippage unless overridden by opts.
func (c *Client) LocalIntents(ctx context.Context, opts ...BuilderOption) (*IntentBuilder, error) {
	m, err := c.Meta(ctx)
	if err != nil {
		return nil, err
	}
	if m.EIP712.Trading.VerifyingContract == (common.Address{}) {
		return nil, fmt.Errorf("veranta: /v2/meta returned no trading EIP-712 domain")
	}
	def := []BuilderOption{}
	if m.Defaults.IntentDeadlineMs > 0 {
		def = append(def, WithDefaultDeadline(time.Duration(m.Defaults.IntentDeadlineMs)*time.Millisecond))
	}
	if m.Defaults.SlippagePercent != "" {
		def = append(def, WithDefaultSlippage(Dec(m.Defaults.SlippagePercent)))
	}
	return NewIntentBuilder(m.EIP712.Trading, append(def, opts...)...), nil
}

// Pair is one entry of GET /v2/pairs.
type Pair struct {
	Index            int    `json:"index"`
	From             string `json:"from"`
	To               string `json:"to"`
	Symbol           string `json:"symbol"`
	GroupIndex       int    `json:"groupIndex"`
	IsPairListed     bool   `json:"isPairListed"`
	CloseOnly        bool   `json:"closeOnly"`
	IsPnlTypeAllowed bool   `json:"isPnlTypeAllowed"`
	Leverages        struct {
		MinLeverage    float64 `json:"minLeverage"`
		MaxLeverage    float64 `json:"maxLeverage"`
		PnlMinLeverage float64 `json:"pnlMinLeverage"`
		PnlMaxLeverage float64 `json:"pnlMaxLeverage"`
	} `json:"leverages"`
	PairMinLevPosUSDC float64 `json:"pairMinLevPosUSDC"`
	PairOI            float64 `json:"pairOI"`
	PairMaxOI         float64 `json:"pairMaxOI"`
	MaxWalletOI       float64 `json:"maxWalletOI"`
	LazerFeed         *struct {
		FeedID     int    `json:"feedId"`
		Exponent   int    `json:"exponent"`
		MinChannel string `json:"minChannel"`
		State      string `json:"state"`
	} `json:"lazerFeed"`
	Feed     json.RawMessage `json:"feed"`
	Schedule *struct {
		IsOpen    bool  `json:"isOpen"`
		NextOpen  int64 `json:"nextOpen"`
		NextClose int64 `json:"nextClose"`
	} `json:"schedule"`
}

// Pairs lists every tradable pair (the pair catalog; cached server-side for a few minutes).
func (c *Client) Pairs(ctx context.Context) ([]Pair, error) {
	var p []Pair
	if err := c.do(ctx, http.MethodGet, c.net.TxBuilderURL, "/v2/pairs", nil, nil, &p, true); err != nil {
		return nil, err
	}
	return p, nil
}

// SuggestNonce asks the server for a free intent nonce (not needed with the local builder's random nonces).
func (c *Client) SuggestNonce(ctx context.Context, trader common.Address) (*big.Int, error) {
	var out struct {
		Nonce U256 `json:"nonce"`
	}
	q := url.Values{"trader": {trader.Hex()}}
	if err := c.do(ctx, http.MethodGet, c.net.TxBuilderURL, "/v2/nonce", q, nil, &out, true); err != nil {
		return nil, err
	}
	return out.Nonce.Int, nil
}

// NonceUsed reports whether a nonce is already consumed on the TradingRouter bitmap.
func (c *Client) NonceUsed(ctx context.Context, trader common.Address, nonce *big.Int) (bool, error) {
	var out struct {
		Used bool `json:"used"`
	}
	q := url.Values{"trader": {trader.Hex()}, "check": {nonce.String()}}
	if err := c.do(ctx, http.MethodGet, c.net.TxBuilderURL, "/v2/nonce", q, nil, &out, true); err != nil {
		return false, err
	}
	return out.Used, nil
}

// StoredTrade is an on-chain Trade struct (USDC 1e6, prices/leverage 1e10, all as big integers).
type StoredTrade struct {
	Trader           common.Address `json:"trader"`
	PairIndex        U256           `json:"pairIndex"`
	Index            U256           `json:"index"`
	InitialPosToken  U256           `json:"initialPosToken"`
	PositionSizeUSDC U256           `json:"positionSizeUSDC"` // the COLLATERAL despite the name
	OpenPrice        U256           `json:"openPrice"`
	Buy              bool           `json:"buy"`
	Leverage         U256           `json:"leverage"`
	TP               U256           `json:"tp"`
	SL               U256           `json:"sl"`
	Timestamp        U256           `json:"timestamp"` // open timestamp: pass to close intents
}

// PositionEntry is one open position.
type PositionEntry struct {
	Trade     StoredTrade `json:"trade"`
	TradeInfo struct {
		OpenInterestUSDC  U256 `json:"openInterestUSDC"`
		TpLastUpdated     U256 `json:"tpLastUpdated"`
		SlLastUpdated     U256 `json:"slLastUpdated"`
		BeingMarketClosed bool `json:"beingMarketClosed"`
		LossProtection    U256 `json:"lossProtection"`
	} `json:"tradeInfo"`
	RolloverFee      U256 `json:"rolloverFee"`
	LiquidationPrice U256 `json:"liquidationPrice"`
	IsPnl            bool `json:"isPnl"`
	CoinExposure     U256 `json:"coinExposure"`
}

// LimitOrderEntry is one pending limit order.
type LimitOrderEntry struct {
	Order struct {
		Trader       common.Address `json:"trader"`
		PairIndex    U256           `json:"pairIndex"`
		Index        U256           `json:"index"`
		PositionSize U256           `json:"positionSize"`
		Buy          bool           `json:"buy"`
		Leverage     U256           `json:"leverage"`
		TP           U256           `json:"tp"`
		SL           U256           `json:"sl"`
		Price        U256           `json:"price"`
		SlippageP    U256           `json:"slippageP"`
		Block        U256           `json:"block"`
		ExecutionFee U256           `json:"executionFee"`
	} `json:"order"`
	LiquidationPrice U256 `json:"liquidationPrice"`
	OrderType        int  `json:"orderType"`
	CoinExposure     U256 `json:"coinExposure"`
}

// Positions is GET /v2/positions.
type Positions struct {
	Trader common.Address    `json:"trader"`
	Trades []PositionEntry   `json:"trades"`
	Orders []LimitOrderEntry `json:"orders"`
}

// Positions lists a trader's open positions and pending limit orders.
func (c *Client) Positions(ctx context.Context, trader common.Address) (*Positions, error) {
	var p Positions
	q := url.Values{"trader": {trader.Hex()}}
	if err := c.do(ctx, http.MethodGet, c.net.TxBuilderURL, "/v2/positions", q, nil, &p, true); err != nil {
		return nil, err
	}
	return &p, nil
}

// Trading fetches the pair snapshot GET {data}/v2/trading (no envelope). It is returned as a generic
// tree because it is deep-merged with Socket.IO diffs (see StreamPairData).
func (c *Client) Trading(ctx context.Context) (map[string]interface{}, error) {
	var out map[string]interface{}
	if err := c.do(ctx, http.MethodGet, c.net.DataURL, "/v2/trading", nil, nil, &out, false); err != nil {
		return nil, err
	}
	return out, nil
}

// ---- server-built intents (slower than LocalIntents; useful for validation and as a cross-check) ----

// BuildIntent POSTs to /v2/intents/{open,open-coin,close,close-coin,increase,increase-coin} and returns the
// typed-data intent. params is the endpoint's JSON body (a struct or map using the API's field names, e.g.
// {"pair":"ETH/USD","trader":"0x..","side":"long","collateralUsdc":100,"leverage":10}).
// The returned intent still has to pass Intent.Verify (SignIntent does it). For PnL pairs call SetPnL(true)
// on close intents (open intents carry it in `_type`).
func (c *Client) BuildIntent(ctx context.Context, kind string, params any) (*Intent, error) {
	var path string
	switch kind {
	case KindOpen:
		path = endpointOpen
	case KindOpenCoin:
		path = endpointOpenCoin
	case KindClose:
		path = endpointClose
	case KindCloseCoin:
		path = endpointCloseCoin
	case KindIncrease:
		path = endpointIncrease
	case KindIncreaseCoin:
		path = endpointIncCoin
	default:
		return nil, fmt.Errorf("veranta: unknown intent kind %q", kind)
	}
	var in Intent
	if err := c.do(ctx, http.MethodPost, c.net.TxBuilderURL, path, nil, params, &in, true); err != nil {
		return nil, err
	}
	if in.Types == nil {
		return nil, fmt.Errorf("veranta: %s returned no EIP-712 types", path)
	}
	if err := in.normalize(); err != nil {
		return nil, err
	}
	if err := in.ensureOrderType(); err != nil {
		return nil, err
	}
	return &in, nil
}
