package veranta

import (
	"encoding/json"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
)

// Event types emitted by batched-market (SSE and the status endpoint).
const (
	EventMarketOrderAccepted   = "MarketOrderAccepted"  // seq 0; payload {trackingId}
	EventMarketOrderInitiated  = "MarketOrderInitiated" // open/close tx submitted
	EventIncreaseRequested     = "IncreasePositionRequested"
	EventAttemptFailed         = "AttemptFailed"         // non-terminal
	EventMarketOrderExecuted   = "MarketOrderExecuted"   // terminal (open/close)
	EventPositionSizeIncreased = "PositionSizeIncreased" // terminal (increase)
	EventMarketOrderCanceled   = "MarketOrderCanceled"   // terminal: protocol declined the fill (e.g. slippage)
	EventError                 = "Error"                 // terminal, except STREAM_TIMEOUT
)

// Service error codes carried by AttemptFailed / Error events. Anything else is a bare Veranta contract error
// name (WrongSl, HighSlippage, …). Branch on Code, never on Message.
const (
	CodeNoPrice           = "NO_PRICE"
	CodeSpreadBlocked     = "SPREAD_BLOCKED"
	CodeSpreadUnavailable = "SPREAD_UNAVAILABLE"
	CodeSubmissionFailed  = "SUBMISSION_FAILED"
	CodeAttemptsExhausted = "ATTEMPTS_EXHAUSTED"
	CodeTxNotExecuted     = "TX_NOT_EXECUTED"
	CodeStreamTimeout     = "STREAM_TIMEOUT" // this connection's view expired; the order may still execute
	CodeEnqueueFailed     = "ENQUEUE_FAILED" // the request never reached the queue
)

// Event is one batched-market lifecycle event.
type Event struct {
	Seq  int64           // monotonic per trackingId; -1 when the event carried no id (STREAM_TIMEOUT)
	Type string          // see Event* constants; unknown types must be ignored as non-terminal
	Data json.RawMessage // payload JSON; decode with Payload / DecodeEvent
	At   int64           // unix ms, only present on status replays
}

// UnmarshalJSON accepts the status-endpoint shape {seq,type,payload,at} (and {seq,type,data}).
func (e *Event) UnmarshalJSON(b []byte) error {
	var raw struct {
		Seq     *int64          `json:"seq"`
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
		Data    json.RawMessage `json:"data"`
		At      int64           `json:"at"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	e.Seq = -1
	if raw.Seq != nil {
		e.Seq = *raw.Seq
	}
	e.Type, e.At = raw.Type, raw.At
	e.Data = raw.Payload
	if len(e.Data) == 0 {
		e.Data = raw.Data
	}
	return nil
}

// Terminal reports whether this event ends the order lifecycle. A STREAM_TIMEOUT Error is not terminal: it is
// only this connection's view expiring, the order may still execute — replay with Status/Wait.
func (e Event) Terminal() bool {
	switch e.Type {
	case EventMarketOrderExecuted, EventPositionSizeIncreased, EventMarketOrderCanceled:
		return true
	case EventError:
		var p ErrorPayload
		if json.Unmarshal(e.Data, &p) == nil && p.Code == CodeStreamTimeout {
			return false
		}
		return true
	}
	return false
}

// StoredTradeFill is the on-chain trade inside a fill (`t`).
type StoredTradeFill = StoredTrade

type OrderAccepted struct {
	TrackingID string `json:"trackingId"`
}

type OrderInitiated struct {
	OrderID         U256           `json:"orderId"`
	Trader          common.Address `json:"trader"`
	PairIndex       U256           `json:"pairIndex"`
	Open            bool           `json:"open"`
	IsBuy           bool           `json:"isBuy"`
	IsPnl           bool           `json:"isPnl"`
	TransactionHash string         `json:"transactionHash"`
}

type IncreaseRequested struct {
	OrderID             U256           `json:"orderId"`
	Trader              common.Address `json:"trader"`
	PairIndex           U256           `json:"pairIndex"`
	Index               U256           `json:"index"`
	IsBuy               bool           `json:"isBuy"`
	IsPnl               bool           `json:"isPnl"`
	AddedCollateral     U256           `json:"addedCollateral"`
	CoinExposure        U256           `json:"coinExposure"`
	IsCoinExposureFixed bool           `json:"isCoinExposureFixed"`
	TransactionHash     string         `json:"transactionHash"`
}

// OrderExecuted is the terminal fill for opens and closes. Raw units: USDC 1e6; price, leverage, exposure 1e10.
// On closes PercentProfit and USDCSentToTrader carry the realised outcome; T.InitialPosToken is final collateral.
type OrderExecuted struct {
	OrderID             U256        `json:"orderId"`
	Open                bool        `json:"open"`
	Price               U256        `json:"price"`
	PositionSizeUSDC    U256        `json:"positionSizeUSDC"`
	PercentProfit       U256        `json:"percentProfit"`
	USDCSentToTrader    U256        `json:"usdcSentToTrader"`
	IsPnl               bool        `json:"isPnl"`
	CoinExposure        U256        `json:"coinExposure"`
	IsCoinExposureFixed bool        `json:"isCoinExposureFixed"`
	T                   StoredTrade `json:"t"`
	TransactionHash     string      `json:"transactionHash"`
}

// PositionIncreased is the terminal event for increases (no price / percentProfit / usdcSentToTrader).
type PositionIncreased struct {
	OrderID             U256        `json:"orderId"`
	IsPnl               bool        `json:"isPnl"`
	CoinExposureAdded   U256        `json:"coinExposureAdded"`
	IsCoinExposureFixed bool        `json:"isCoinExposureFixed"`
	T                   StoredTrade `json:"t"` // blended resulting position
	TransactionHash     string      `json:"transactionHash"`
}

type OrderCanceled struct {
	OrderID         U256           `json:"orderId"`
	Trader          common.Address `json:"trader"`
	PairIndex       U256           `json:"pairIndex"`
	TransactionHash string         `json:"transactionHash"`
}

type AttemptFailed struct {
	Attempt   int    `json:"attempt"`
	Code      string `json:"code"`
	Message   string `json:"message"`
	WillRetry bool   `json:"willRetry"`
}

type ErrorPayload struct {
	Status     string `json:"status"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	TrackingID string `json:"trackingId"`
}

// DecodeEvent decodes an event payload into T (one of the payload structs above).
func DecodeEvent[T any](e Event) (T, error) {
	var v T
	if len(e.Data) == 0 {
		return v, fmt.Errorf("veranta: event %s has no payload", e.Type)
	}
	if err := json.Unmarshal(e.Data, &v); err != nil {
		return v, fmt.Errorf("veranta: decoding %s payload: %w", e.Type, err)
	}
	return v, nil
}

// Payload decodes the event into its typed struct (pointer), or returns the raw JSON for unknown types.
func (e Event) Payload() (any, error) {
	switch e.Type {
	case EventMarketOrderAccepted:
		return ptr(DecodeEvent[OrderAccepted](e))
	case EventMarketOrderInitiated:
		return ptr(DecodeEvent[OrderInitiated](e))
	case EventIncreaseRequested:
		return ptr(DecodeEvent[IncreaseRequested](e))
	case EventAttemptFailed:
		return ptr(DecodeEvent[AttemptFailed](e))
	case EventMarketOrderExecuted:
		return ptr(DecodeEvent[OrderExecuted](e))
	case EventPositionSizeIncreased:
		return ptr(DecodeEvent[PositionIncreased](e))
	case EventMarketOrderCanceled:
		return ptr(DecodeEvent[OrderCanceled](e))
	case EventError:
		return ptr(DecodeEvent[ErrorPayload](e))
	}
	return e.Data, nil
}

func ptr[T any](v T, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// OrderError is a terminal Error event: execution failed, bad intent, no price, retries exhausted, ...
type OrderError struct {
	Code       string
	Message    string
	TrackingID string
}

func (e *OrderError) Error() string {
	return fmt.Sprintf("veranta: order %s failed: %s: %s", e.TrackingID, e.Code, e.Message)
}

// OrderCanceledError means the transaction succeeded but the protocol declined the fill (e.g. slippage). It is a
// market outcome, not a service failure.
type OrderCanceledError struct {
	TrackingID string
	Canceled   OrderCanceled
}

func (e *OrderCanceledError) Error() string {
	return fmt.Sprintf("veranta: order %s canceled by protocol (tx %s)", e.TrackingID, e.Canceled.TransactionHash)
}
