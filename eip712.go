package veranta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/common/math"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// Intent kinds == EIP-712 primary type names == tx-builder `intent` values.
const (
	KindOpen          = "OpenTradeReq"
	KindOpenCoin      = "OpenTradeCoinExposureReq"
	KindClose         = "CloseTradeReq"
	KindCloseCoin     = "CloseTradeCoinExposureReq"
	KindIncrease      = "IncreasePositionSizeReq"
	KindIncreaseCoin  = "IncreasePositionSizeWithCoinExposureReq"
	endpointOpen      = "/v2/intents/open"
	endpointOpenCoin  = "/v2/intents/open-coin"
	endpointClose     = "/v2/intents/close"
	endpointCloseCoin = "/v2/intents/close-coin"
	endpointIncrease  = "/v2/intents/increase"
	endpointIncCoin   = "/v2/intents/increase-coin"
)

// AggregatorOrderType is the `orderType` sent to POST /market/execute-batched.
type AggregatorOrderType int

const (
	MarketOpen                   AggregatorOrderType = 0
	MarketClose                  AggregatorOrderType = 1
	MarketOpenPnl                AggregatorOrderType = 6
	MarketClosePnl               AggregatorOrderType = 7
	IncreaseSize                 AggregatorOrderType = 9
	MarketOpenWithCoinExposure   AggregatorOrderType = 12
	MarketOpenPnlWithCoinExp     AggregatorOrderType = 13
	IncreaseSizeWithCoinExposure AggregatorOrderType = 14
	MarketCloseWithCoinExposure  AggregatorOrderType = 15
	MarketClosePnlWithCoinExp    AggregatorOrderType = 16
)

// openOrderType is the `_type` field inside Open* messages (/v2/meta enums.openOrderType).
const (
	openTypeMarket    = 0
	openTypeMarketPnl = 3
)

// OrderTypeFor maps an intent kind (+ PnL pair flag) to the batched-market orderType.
func OrderTypeFor(kind string, pnl bool) (AggregatorOrderType, error) {
	pick := func(normal, p AggregatorOrderType) AggregatorOrderType {
		if pnl {
			return p
		}
		return normal
	}
	switch kind {
	case KindOpen:
		return pick(MarketOpen, MarketOpenPnl), nil
	case KindOpenCoin:
		return pick(MarketOpenWithCoinExposure, MarketOpenPnlWithCoinExp), nil
	case KindClose:
		return pick(MarketClose, MarketClosePnl), nil
	case KindCloseCoin:
		return pick(MarketCloseWithCoinExposure, MarketClosePnlWithCoinExp), nil
	case KindIncrease:
		return IncreaseSize, nil
	case KindIncreaseCoin:
		return IncreaseSizeWithCoinExposure, nil
	}
	return 0, fmt.Errorf("veranta: unknown intent kind %q", kind)
}

// Domain is an EIP-712 domain as returned by /v2/meta and the intent endpoints.
type Domain struct {
	Name              string         `json:"name"`
	Version           string         `json:"version"`
	ChainID           int64          `json:"chainId"`
	VerifyingContract common.Address `json:"verifyingContract"`
}

func (d Domain) typed() apitypes.TypedDataDomain {
	return apitypes.TypedDataDomain{
		Name:              d.Name,
		Version:           d.Version,
		ChainId:           (*math.HexOrDecimal256)(big.NewInt(d.ChainID)),
		VerifyingContract: d.VerifyingContract.Hex(),
	}
}

// Type tables. These mirror what tx-builder returns in `types` (verified against the live API);
// the golden-vector tests in this repo re-check them byte for byte.
var (
	tradeFields = []apitypes.Type{
		{Name: "trader", Type: "address"},
		{Name: "pairIndex", Type: "uint256"},
		{Name: "index", Type: "uint256"},
		{Name: "initialPosToken", Type: "uint256"},
		{Name: "positionSizeUSDC", Type: "uint256"},
		{Name: "openPrice", Type: "uint256"},
		{Name: "buy", Type: "bool"},
		{Name: "leverage", Type: "uint256"},
		{Name: "tp", Type: "uint256"},
		{Name: "sl", Type: "uint256"},
		{Name: "timestamp", Type: "uint256"},
	}
	updateFields = []apitypes.Type{
		{Name: "trader", Type: "address"},
		{Name: "pairIndex", Type: "uint256"},
		{Name: "index", Type: "uint256"},
		{Name: "openPrice", Type: "uint256"},
		{Name: "initialPosToken", Type: "uint256"},
		{Name: "leverage", Type: "uint256"},
	}
)

func u256(name string) apitypes.Type { return apitypes.Type{Name: name, Type: "uint256"} }

// typesFor returns the EIP-712 type table (without EIP712Domain) for a primary type.
func typesFor(kind string) (apitypes.Types, error) {
	switch kind {
	case KindOpen:
		return apitypes.Types{
			KindOpen: {{Name: "_t", Type: "Trade"}, {Name: "_type", Type: "uint8"}, u256("_slippageP"), u256("_deadline"), u256("_nonce")},
			"Trade":  tradeFields,
		}, nil
	case KindOpenCoin:
		return apitypes.Types{
			KindOpenCoin: {{Name: "_t", Type: "Trade"}, {Name: "_type", Type: "uint8"}, u256("_coinExposure"), u256("_minLeverage"), u256("_maxLeverage"), u256("_slippageP"), u256("_deadline"), u256("_nonce")},
			"Trade":      tradeFields,
		}, nil
	case KindClose:
		return apitypes.Types{
			KindClose: {{Name: "_trader", Type: "address"}, u256("_pairIndex"), u256("_index"), u256("_openTimestamp"), u256("_amount"), u256("_wantedPrice"), u256("_deadline"), u256("_nonce")},
		}, nil
	case KindCloseCoin:
		return apitypes.Types{
			KindCloseCoin: {{Name: "_trader", Type: "address"}, u256("_pairIndex"), u256("_index"), u256("_openTimestamp"), u256("_coinExposure"), u256("_wantedPrice"), u256("_deadline"), u256("_nonce")},
		}, nil
	case KindIncrease:
		return apitypes.Types{
			KindIncrease:         {{Name: "_updateInfo", Type: "UpdatePositionSize"}, u256("_slippageP"), u256("_deadline"), u256("_nonce")},
			"UpdatePositionSize": updateFields,
		}, nil
	case KindIncreaseCoin:
		return apitypes.Types{
			KindIncreaseCoin:     {{Name: "_updateInfo", Type: "UpdatePositionSize"}, u256("_coinExposure"), u256("_minLeverage"), u256("_maxLeverage"), u256("_slippageP"), u256("_deadline"), u256("_nonce")},
			"UpdatePositionSize": updateFields,
		}, nil
	}
	return nil, fmt.Errorf("veranta: unknown intent kind %q", kind)
}

// Intent is a typed-data intent ready to be hashed, signed and submitted. It has the same shape as the
// `data` object returned by POST /v2/intents/*, so server-built intents decode straight into it.
type Intent struct {
	Kind          string                 `json:"intent"`
	SignerRule    string                 `json:"signerRule,omitempty"`
	Domain        Domain                 `json:"domain"`
	PrimaryType   string                 `json:"primaryType"`
	Types         apitypes.Types         `json:"types"`
	Message       map[string]interface{} `json:"message"`
	Digest        common.Hash            `json:"digest"`
	EncodedIntent hexutil.Bytes          `json:"encodedIntent"`
	Meta          json.RawMessage        `json:"meta,omitempty"`

	// OrderType is what must be sent as `orderType` on submission. Not part of the server JSON; set by
	// the local builder, or derived for server-built intents (see Client.BuildIntent / SetPnL).
	OrderType AggregatorOrderType `json:"-"`

	orderTypeSet bool
}

// SetPnL recomputes OrderType for a PnL-pair (true) or regular pair (false). Increases have no PnL variant.
func (i *Intent) SetPnL(pnl bool) error {
	ot, err := OrderTypeFor(i.PrimaryType, pnl)
	if err != nil {
		return err
	}
	i.OrderType, i.orderTypeSet = ot, true
	return nil
}

// ensureOrderType derives OrderType for intents that were decoded from JSON rather than built here (a zero
// OrderType would silently mean MARKET_OPEN). Open intents carry the PnL flag in `_type`; for close intents
// call SetPnL(true) beforehand on PnL pairs.
func (i *Intent) ensureOrderType() error {
	if i.orderTypeSet {
		return nil
	}
	pnl := false
	if i.PrimaryType == KindOpen || i.PrimaryType == KindOpenCoin {
		if t, err := toBig(i.Message["_type"]); err == nil && t.Int64() == openTypeMarketPnl {
			pnl = true
		}
	}
	return i.SetPnL(pnl)
}

// finalize normalises the message and fills Digest and EncodedIntent.
func (i *Intent) finalize() error {
	if err := i.normalize(); err != nil {
		return err
	}
	d, err := i.HashTypedData()
	if err != nil {
		return err
	}
	e, err := i.AbiEncode()
	if err != nil {
		return err
	}
	i.Digest, i.EncodedIntent = d, e
	return nil
}

// normalize rewrites every uint in Message as a decimal string (server JSON mixes numbers and strings).
func (i *Intent) normalize() error {
	n, err := normalizeStruct(i.Types, i.PrimaryType, i.Message)
	if err != nil {
		return err
	}
	i.Message = n
	return nil
}

func normalizeStruct(types apitypes.Types, typ string, msg map[string]interface{}) (map[string]interface{}, error) {
	fields, ok := types[typ]
	if !ok {
		return nil, fmt.Errorf("veranta: type %q not in type table", typ)
	}
	out := make(map[string]interface{}, len(fields))
	for _, f := range fields {
		v, present := msg[f.Name]
		if !present {
			return nil, fmt.Errorf("veranta: message missing field %s.%s", typ, f.Name)
		}
		if _, isStruct := types[f.Type]; isStruct {
			sub, err := asMap(v)
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", typ, f.Name, err)
			}
			nv, err := normalizeStruct(types, f.Type, sub)
			if err != nil {
				return nil, err
			}
			out[f.Name] = nv
			continue
		}
		switch {
		case f.Type == "address":
			s, ok := v.(string)
			if !ok || !common.IsHexAddress(s) {
				return nil, fmt.Errorf("%s.%s: bad address %v", typ, f.Name, v)
			}
			out[f.Name] = common.HexToAddress(s).Hex()
		case f.Type == "bool":
			b, ok := v.(bool)
			if !ok {
				return nil, fmt.Errorf("%s.%s: bad bool %v", typ, f.Name, v)
			}
			out[f.Name] = b
		case strings.HasPrefix(f.Type, "uint"):
			b, err := toBig(v)
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", typ, f.Name, err)
			}
			out[f.Name] = b.String()
		default:
			return nil, fmt.Errorf("veranta: unsupported EIP-712 field type %q", f.Type)
		}
	}
	return out, nil
}

func asMap(v interface{}) (map[string]interface{}, error) {
	if m, ok := v.(map[string]interface{}); ok { // apitypes.TypedDataMessage is an alias of this
		return m, nil
	}
	return nil, fmt.Errorf("expected object, got %T", v)
}

func toBig(v interface{}) (*big.Int, error) {
	switch x := v.(type) {
	case string:
		b, ok := new(big.Int).SetString(x, 0)
		if !ok {
			return nil, fmt.Errorf("bad integer %q", x)
		}
		if b.Sign() < 0 {
			return nil, fmt.Errorf("negative integer %q", x)
		}
		return b, nil
	case *big.Int:
		return new(big.Int).Set(x), nil
	case json.Number:
		return toBig(x.String())
	case float64:
		if x != float64(int64(x)) || x < 0 {
			return nil, fmt.Errorf("bad integer %v", x)
		}
		return big.NewInt(int64(x)), nil
	case int:
		return big.NewInt(int64(x)), nil
	case int64:
		return big.NewInt(x), nil
	case uint64:
		return new(big.Int).SetUint64(x), nil
	}
	return nil, fmt.Errorf("bad integer %v (%T)", v, v)
}

// HashTypedData returns the EIP-712 digest (keccak256(0x1901 || domainSeparator || hashStruct(message))).
func (i *Intent) HashTypedData() (common.Hash, error) {
	types := apitypes.Types{
		"EIP712Domain": {
			{Name: "name", Type: "string"},
			{Name: "version", Type: "string"},
			{Name: "chainId", Type: "uint256"},
			{Name: "verifyingContract", Type: "address"},
		},
	}
	for k, v := range i.Types {
		types[k] = v
	}
	td := apitypes.TypedData{
		Types:       types,
		PrimaryType: i.PrimaryType,
		Domain:      i.Domain.typed(),
		Message:     apitypes.TypedDataMessage(i.Message),
	}
	h, _, err := apitypes.TypedDataAndHash(td)
	if err != nil {
		return common.Hash{}, fmt.Errorf("veranta: hashing %s: %w", i.PrimaryType, err)
	}
	return common.BytesToHash(h), nil
}

// AbiEncode returns abi.encode(struct) — the `userIntent` bytes for batched-market. Every intent struct
// is fully static, so this is the concatenation of 32-byte words of its (flattened) fields.
func (i *Intent) AbiEncode() ([]byte, error) {
	var buf bytes.Buffer
	if err := abiEncodeStruct(&buf, i.Types, i.PrimaryType, i.Message); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func abiEncodeStruct(buf *bytes.Buffer, types apitypes.Types, typ string, msg map[string]interface{}) error {
	fields, ok := types[typ]
	if !ok {
		return fmt.Errorf("veranta: type %q not in type table", typ)
	}
	for _, f := range fields {
		v := msg[f.Name]
		if _, isStruct := types[f.Type]; isStruct {
			sub, err := asMap(v)
			if err != nil {
				return fmt.Errorf("%s.%s: %w", typ, f.Name, err)
			}
			if err := abiEncodeStruct(buf, types, f.Type, sub); err != nil {
				return err
			}
			continue
		}
		switch {
		case f.Type == "address":
			s, _ := v.(string)
			buf.Write(common.LeftPadBytes(common.HexToAddress(s).Bytes(), 32))
		case f.Type == "bool":
			b, _ := v.(bool)
			w := make([]byte, 32)
			if b {
				w[31] = 1
			}
			buf.Write(w)
		case strings.HasPrefix(f.Type, "uint"):
			b, err := toBig(v)
			if err != nil {
				return fmt.Errorf("%s.%s: %w", typ, f.Name, err)
			}
			if b.BitLen() > 256 {
				return fmt.Errorf("%s.%s: exceeds 256 bits", typ, f.Name)
			}
			buf.Write(common.LeftPadBytes(b.Bytes(), 32))
		default:
			return fmt.Errorf("veranta: unsupported EIP-712 field type %q", f.Type)
		}
	}
	return nil
}

// DigestMismatchError means the locally recomputed hash or encoding differs from what the server sent.
// Nothing must be signed. Never retry; upgrade the library or report it.
type DigestMismatchError struct {
	What      string // "digest" or "encodedIntent"
	Local     string
	Remote    string
	PrimaryTy string
}

func (e *DigestMismatchError) Error() string {
	return fmt.Sprintf("veranta: %s mismatch for %s: local %s != server %s", e.What, e.PrimaryTy, e.Local, e.Remote)
}

// Verify recomputes the digest and abi encoding from the message and compares them with the values the
// intent carries (as sent by tx-builder). Always call it on server-built intents before signing;
// Signer.SignIntent does so for you.
func (i *Intent) Verify() error {
	if err := i.normalize(); err != nil {
		return err
	}
	d, err := i.HashTypedData()
	if err != nil {
		return err
	}
	if d != i.Digest {
		return &DigestMismatchError{What: "digest", Local: d.Hex(), Remote: i.Digest.Hex(), PrimaryTy: i.PrimaryType}
	}
	e, err := i.AbiEncode()
	if err != nil {
		return err
	}
	if !bytes.Equal(e, i.EncodedIntent) {
		return &DigestMismatchError{What: "encodedIntent", Local: hexutil.Encode(e), Remote: i.EncodedIntent.String(), PrimaryTy: i.PrimaryType}
	}
	return nil
}
