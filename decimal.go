package veranta

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// On-chain scaling factors.
const (
	USDCDecimals  = 6  // USDC amounts
	E10Decimals   = 10 // prices, leverage, slippage percent, coin exposure
	slippageScale = E10Decimals
)

// Dec is a human-unit decimal such as "100", "0.3" or "2107.4319518".
// It is a string so that no precision is lost to float64; use DecF for float literals.
type Dec string

// DecF converts a float64 to a Dec using the shortest exact representation.
func DecF(f float64) Dec { return Dec(strconv.FormatFloat(f, 'f', -1, 64)) }

// IsZero reports whether the value is unset or empty.
func (d Dec) IsZero() bool { return strings.TrimSpace(string(d)) == "" }

// Scale returns d * 10^decimals as an integer, truncating toward zero. Negative values are rejected.
func (d Dec) Scale(decimals int) (*big.Int, error) {
	s := strings.TrimSpace(string(d))
	if s == "" {
		return nil, fmt.Errorf("veranta: empty decimal")
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, fmt.Errorf("veranta: invalid decimal %q", s)
	}
	if r.Sign() < 0 {
		return nil, fmt.Errorf("veranta: negative decimal %q", s)
	}
	f := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)
	r.Mul(r, new(big.Rat).SetInt(f))
	return new(big.Int).Quo(r.Num(), r.Denom()), nil
}

// U256 is an unsigned-ish big integer that JSON-decodes from either a decimal string or a bare number
// (the API uses both) and always encodes as a decimal string. The embedded *big.Int is nil when the
// field was absent.
type U256 struct{ *big.Int }

// NewU256 wraps v.
func NewU256(v *big.Int) U256 { return U256{v} }

func (u *U256) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	if s == "" || s == "null" {
		u.Int = nil
		return nil
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		// tolerate "1.5e3"-style bare numbers that are still integers
		r, ok2 := new(big.Rat).SetString(s)
		if !ok2 || !r.IsInt() {
			return fmt.Errorf("veranta: invalid integer %q", s)
		}
		v = new(big.Int).Set(r.Num())
	}
	u.Int = v
	return nil
}

func (u U256) MarshalJSON() ([]byte, error) {
	if u.Int == nil {
		return []byte("null"), nil
	}
	return json.Marshal(u.Int.String())
}

// Float returns the value divided by 10^decimals as a float64 (lossy; for display only).
func (u U256) Float(decimals int) float64 {
	if u.Int == nil {
		return 0
	}
	f := new(big.Float).SetInt(u.Int)
	f.Quo(f, new(big.Float).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)))
	out, _ := f.Float64()
	return out
}
