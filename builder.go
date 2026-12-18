package veranta

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

// IntentBuilder builds market intents locally with zero network calls (the "MM fast path").
// Create it once from the /v2/meta EIP-712 domain (Client.LocalIntents) and reuse it; it is safe for
// concurrent use. The caller supplies prices (e.g. from a price stream) — the builder never fetches any.
type IntentBuilder struct {
	domain          Domain
	nonce           func() (*big.Int, error)
	now             func() time.Time
	defaultDeadline time.Duration
	defaultSlippage Dec
}

// BuilderOption customises an IntentBuilder.
type BuilderOption func(*IntentBuilder)

// WithNonceSource replaces the default CSPRNG 256-bit nonce source (e.g. with a pre-allocated pool).
// Nonces live in an unordered bitmap, so any unused value works; they only need to be unique per signer.
func WithNonceSource(f func() (*big.Int, error)) BuilderOption {
	return func(b *IntentBuilder) { b.nonce = f }
}

// WithDefaultDeadline sets how far in the future the deadline lands when a request leaves it zero (default 2m).
func WithDefaultDeadline(d time.Duration) BuilderOption {
	return func(b *IntentBuilder) { b.defaultDeadline = d }
}

// WithDefaultSlippage sets the slippage percent used when a request leaves it empty (default "1").
func WithDefaultSlippage(p Dec) BuilderOption {
	return func(b *IntentBuilder) { b.defaultSlippage = p }
}

// WithClock overrides time.Now (tests).
func WithClock(now func() time.Time) BuilderOption {
	return func(b *IntentBuilder) { b.now = now }
}

// NewIntentBuilder returns a builder for the given trading EIP-712 domain
// (Meta.EIP712.Trading). Prefer Client.LocalIntents, which fetches and validates it.
func NewIntentBuilder(domain Domain, opts ...BuilderOption) *IntentBuilder {
	b := &IntentBuilder{
		domain:          domain,
		nonce:           randomNonce,
		now:             time.Now,
		defaultDeadline: 2 * time.Minute,
		defaultSlippage: "1",
	}
	for _, o := range opts {
		o(b)
	}
	return b
}

// Domain returns the EIP-712 domain intents are signed under.
func (b *IntentBuilder) Domain() Domain { return b.domain }

func randomNonce() (*big.Int, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return nil, err
	}
	return new(big.Int).SetBytes(buf[:]), nil
}

// Common holds the fields shared by every intent.
type Common struct {
	Trader    common.Address // the position owner (not the signer, if a delegate signs)
	PairIndex uint64         // from the pair catalog (Client.Pairs)
	Nonce     *big.Int       // optional; random 256-bit when nil
	Deadline  time.Time      // optional; now + default deadline when zero. Encoded as unix MILLISECONDS
}

// OpenParams opens a USDC-sized position: you pick collateral and leverage.
type OpenParams struct {
	Common
	Long            bool
	CollateralUSDC  Dec  // human USDC, e.g. "100"
	Leverage        Dec  // plain multiplier, e.g. "10"
	OpenPrice       Dec  // reference price in USD (from your price feed)
	SlippagePercent Dec  // human percent, e.g. "0.3"; default "1"
	TakeProfit      Dec  // optional USD price; empty = none
	StopLoss        Dec  // optional USD price; empty = none
	PnL             bool // true only on PnL-type pairs (market_pnl path)
}

// OpenCoinParams opens a coin-sized position: you pick the base-asset exposure; leverage floats in
// [MinLeverage, MaxLeverage] around the reference Leverage. Min/max come from the pair's `leverages`.
type OpenCoinParams struct {
	OpenParams
	CoinExposure Dec // base-asset units, e.g. "0.5" = 0.5 ETH on ETH/USD
	MinLeverage  Dec
	MaxLeverage  Dec
}

// CloseParams closes (part of) a position by USDC collateral.
type CloseParams struct {
	Common
	TradeIndex     uint64 // Positions().Trades[i].Trade.Index
	OpenTimestamp  uint64 // Positions().Trades[i].Trade.Timestamp — binds the intent to this position instance
	CollateralUSDC Dec    // collateral to close; the full collateral for a full close
	ExpectedPrice  Dec    // slippage reference price in USD
	PnL            bool
}

// CloseCoinParams closes by base-asset exposure.
type CloseCoinParams struct {
	Common
	TradeIndex    uint64
	OpenTimestamp uint64
	CoinExposure  Dec
	ExpectedPrice Dec
	PnL           bool
}

// IncreaseParams adds collateral to an existing position.
type IncreaseParams struct {
	Common
	TradeIndex               uint64
	AdditionalCollateralUSDC Dec
	Leverage                 Dec // applies to the added collateral
	OpenPrice                Dec
	SlippagePercent          Dec
}

// IncreaseCoinParams adds collateral targeting a fixed base-asset exposure.
type IncreaseCoinParams struct {
	IncreaseParams
	CoinExposure Dec
	MinLeverage  Dec
	MaxLeverage  Dec
}

type resolved struct {
	nonce    *big.Int
	deadline *big.Int
}

func (b *IntentBuilder) resolve(c Common) (resolved, error) {
	n := c.Nonce
	if n == nil {
		var err error
		if n, err = b.nonce(); err != nil {
			return resolved{}, fmt.Errorf("veranta: nonce source: %w", err)
		}
	}
	if n.Sign() < 0 || n.BitLen() > 256 {
		return resolved{}, errors.New("veranta: nonce must be an unsigned 256-bit integer")
	}
	dl := c.Deadline
	if dl.IsZero() {
		dl = b.now().Add(b.defaultDeadline)
	}
	return resolved{nonce: n, deadline: big.NewInt(dl.UnixMilli())}, nil
}

// scaler accumulates the first scaling error so builders stay linear.
type scaler struct{ err error }

func (s *scaler) get(name string, d Dec, decimals int) *big.Int {
	if s.err != nil {
		return new(big.Int)
	}
	v, err := d.Scale(decimals)
	if err != nil {
		s.err = fmt.Errorf("%s: %w", name, err)
		return new(big.Int)
	}
	return v
}

func (s *scaler) optional(name string, d Dec, decimals int) *big.Int {
	if d.IsZero() {
		return new(big.Int)
	}
	return s.get(name, d, decimals)
}

func (b *IntentBuilder) slippage(s *scaler, d Dec) *big.Int {
	if d.IsZero() {
		d = b.defaultSlippage
	}
	return s.get("slippagePercent", d, slippageScale)
}

func (b *IntentBuilder) finish(kind string, pnl bool, msg map[string]interface{}) (*Intent, error) {
	types, err := typesFor(kind)
	if err != nil {
		return nil, err
	}
	ot, err := OrderTypeFor(kind, pnl)
	if err != nil {
		return nil, err
	}
	in := &Intent{
		Kind:        kind,
		SignerRule:  "trader-or-delegate",
		Domain:      b.domain,
		PrimaryType: kind,
		Types:       types,
		Message:     msg,
		OrderType:   ot,

		orderTypeSet: true,
	}
	if err := in.finalize(); err != nil {
		return nil, err
	}
	return in, nil
}

func tradeMsg(trader common.Address, pair uint64, long bool, collateral, openPrice, leverage, tp, sl *big.Int) map[string]interface{} {
	return map[string]interface{}{
		"trader":           trader.Hex(),
		"pairIndex":        new(big.Int).SetUint64(pair),
		"index":            "0",
		"initialPosToken":  "0",
		"positionSizeUSDC": collateral,
		"openPrice":        openPrice,
		"buy":              long,
		"leverage":         leverage,
		"tp":               tp,
		"sl":               sl,
		"timestamp":        "0",
	}
}

func openType(pnl bool) int {
	if pnl {
		return openTypeMarketPnl
	}
	return openTypeMarket
}

// OpenTrade builds an OpenTradeReq intent (USDC-sized market open).
func (b *IntentBuilder) OpenTrade(p OpenParams) (*Intent, error) {
	r, err := b.resolve(p.Common)
	if err != nil {
		return nil, err
	}
	var s scaler
	msg := map[string]interface{}{
		"_t": tradeMsg(p.Trader, p.PairIndex, p.Long,
			s.get("collateralUsdc", p.CollateralUSDC, USDCDecimals),
			s.get("openPrice", p.OpenPrice, E10Decimals),
			s.get("leverage", p.Leverage, E10Decimals),
			s.optional("takeProfit", p.TakeProfit, E10Decimals),
			s.optional("stopLoss", p.StopLoss, E10Decimals)),
		"_type":      openType(p.PnL),
		"_slippageP": b.slippage(&s, p.SlippagePercent),
		"_deadline":  r.deadline,
		"_nonce":     r.nonce,
	}
	if s.err != nil {
		return nil, s.err
	}
	return b.finish(KindOpen, p.PnL, msg)
}

// OpenTradeCoin builds an OpenTradeCoinExposureReq intent (coin-sized market open).
func (b *IntentBuilder) OpenTradeCoin(p OpenCoinParams) (*Intent, error) {
	r, err := b.resolve(p.Common)
	if err != nil {
		return nil, err
	}
	var s scaler
	msg := map[string]interface{}{
		"_t": tradeMsg(p.Trader, p.PairIndex, p.Long,
			s.get("collateralUsdc", p.CollateralUSDC, USDCDecimals),
			s.get("openPrice", p.OpenPrice, E10Decimals),
			s.get("leverage", p.Leverage, E10Decimals),
			s.optional("takeProfit", p.TakeProfit, E10Decimals),
			s.optional("stopLoss", p.StopLoss, E10Decimals)),
		"_type":         openType(p.PnL),
		"_coinExposure": s.get("coinExposure", p.CoinExposure, E10Decimals),
		"_minLeverage":  s.get("minLeverage", p.MinLeverage, E10Decimals),
		"_maxLeverage":  s.get("maxLeverage", p.MaxLeverage, E10Decimals),
		"_slippageP":    b.slippage(&s, p.SlippagePercent),
		"_deadline":     r.deadline,
		"_nonce":        r.nonce,
	}
	if s.err != nil {
		return nil, s.err
	}
	return b.finish(KindOpenCoin, p.PnL, msg)
}

// CloseTrade builds a CloseTradeReq intent (USDC-sized market close).
func (b *IntentBuilder) CloseTrade(p CloseParams) (*Intent, error) {
	r, err := b.resolve(p.Common)
	if err != nil {
		return nil, err
	}
	var s scaler
	msg := map[string]interface{}{
		"_trader":        p.Trader.Hex(),
		"_pairIndex":     new(big.Int).SetUint64(p.PairIndex),
		"_index":         new(big.Int).SetUint64(p.TradeIndex),
		"_openTimestamp": new(big.Int).SetUint64(p.OpenTimestamp),
		"_amount":        s.get("collateralToCloseUsdc", p.CollateralUSDC, USDCDecimals),
		"_wantedPrice":   s.get("expectedPrice", p.ExpectedPrice, E10Decimals),
		"_deadline":      r.deadline,
		"_nonce":         r.nonce,
	}
	if s.err != nil {
		return nil, s.err
	}
	return b.finish(KindClose, p.PnL, msg)
}

// CloseTradeCoin builds a CloseTradeCoinExposureReq intent (coin-sized market close).
func (b *IntentBuilder) CloseTradeCoin(p CloseCoinParams) (*Intent, error) {
	r, err := b.resolve(p.Common)
	if err != nil {
		return nil, err
	}
	var s scaler
	msg := map[string]interface{}{
		"_trader":        p.Trader.Hex(),
		"_pairIndex":     new(big.Int).SetUint64(p.PairIndex),
		"_index":         new(big.Int).SetUint64(p.TradeIndex),
		"_openTimestamp": new(big.Int).SetUint64(p.OpenTimestamp),
		"_coinExposure":  s.get("coinExposure", p.CoinExposure, E10Decimals),
		"_wantedPrice":   s.get("expectedPrice", p.ExpectedPrice, E10Decimals),
		"_deadline":      r.deadline,
		"_nonce":         r.nonce,
	}
	if s.err != nil {
		return nil, s.err
	}
	return b.finish(KindCloseCoin, p.PnL, msg)
}

func updateInfoMsg(p IncreaseParams, s *scaler) map[string]interface{} {
	return map[string]interface{}{
		"trader":          p.Trader.Hex(),
		"pairIndex":       new(big.Int).SetUint64(p.PairIndex),
		"index":           new(big.Int).SetUint64(p.TradeIndex),
		"openPrice":       s.get("openPrice", p.OpenPrice, E10Decimals),
		"initialPosToken": s.get("additionalCollateralUsdc", p.AdditionalCollateralUSDC, USDCDecimals),
		"leverage":        s.get("leverage", p.Leverage, E10Decimals),
	}
}

// IncreasePosition builds an IncreasePositionSizeReq intent.
func (b *IntentBuilder) IncreasePosition(p IncreaseParams) (*Intent, error) {
	r, err := b.resolve(p.Common)
	if err != nil {
		return nil, err
	}
	var s scaler
	msg := map[string]interface{}{
		"_updateInfo": updateInfoMsg(p, &s),
		"_slippageP":  b.slippage(&s, p.SlippagePercent),
		"_deadline":   r.deadline,
		"_nonce":      r.nonce,
	}
	if s.err != nil {
		return nil, s.err
	}
	return b.finish(KindIncrease, false, msg)
}

// IncreasePositionCoin builds an IncreasePositionSizeWithCoinExposureReq intent.
func (b *IntentBuilder) IncreasePositionCoin(p IncreaseCoinParams) (*Intent, error) {
	r, err := b.resolve(p.Common)
	if err != nil {
		return nil, err
	}
	var s scaler
	msg := map[string]interface{}{
		"_updateInfo":   updateInfoMsg(p.IncreaseParams, &s),
		"_coinExposure": s.get("coinExposure", p.CoinExposure, E10Decimals),
		"_minLeverage":  s.get("minLeverage", p.MinLeverage, E10Decimals),
		"_maxLeverage":  s.get("maxLeverage", p.MaxLeverage, E10Decimals),
		"_slippageP":    b.slippage(&s, p.SlippagePercent),
		"_deadline":     r.deadline,
		"_nonce":        r.nonce,
	}
	if s.err != nil {
		return nil, s.err
	}
	return b.finish(KindIncreaseCoin, false, msg)
}
