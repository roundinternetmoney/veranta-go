# veranta-go

Go client for the Veranta perp DEX (Base, chain id 8453). REST for requests, SSE for order lifecycle,
Socket.IO (WebSocket) for the live pair-data stream.

```
go get github.com/ethereum/go-ethereum github.com/gorilla/websocket   # only two dependencies
```

## Fast path (market makers)

Bootstrap once, then build + hash + sign every intent offline (~200µs) and POST once:

```go
c := veranta.NewClient(veranta.Mainnet)
b, _ := c.LocalIntents(ctx)                      // one GET /v2/meta
signer, _ := veranta.NewPrivateKeySigner(key)    // wallet key or a delegate (API) key

in, _ := b.OpenTradeCoin(veranta.OpenCoinParams{
    OpenParams: veranta.OpenParams{
        Common: veranta.Common{Trader: trader, PairIndex: 0},
        Long: true, CollateralUSDC: "100", Leverage: "10",
        OpenPrice: "2107.43",          // YOU supply the reference price (price stream)
        SlippagePercent: "0.3",
    },
    CoinExposure: "0.5", MinLeverage: "1", MaxLeverage: "50",   // from Pair.Leverages
})
signed, _ := veranta.SignIntent(signer, in)      // re-verifies digest, signs, v ∈ {27,28}

x, err := c.BatchedMarket().Submit(ctx, signed.ExecuteRequest()) // returns at MarketOrderAccepted
out, err := x.Wait(ctx)                          // SSE → falls back to status polling on stream drop
fill, _ := out.Executed()
```

Errors from `Wait`: `*OrderError` (failed; branch on `.Code`), `*OrderCanceledError` (protocol declined the
fill, e.g. slippage). From `Submit`: `*APIError` 400 = nothing queued, fix and re-sign. **Never re-POST an
accepted order**; to retry, build a new intent (new nonce). Mutating requests are never auto-retried.

Builders: `OpenTrade`, `OpenTradeCoin`, `CloseTrade`, `CloseTradeCoin`, `IncreasePosition`,
`IncreasePositionCoin`. Close intents need `OpenTimestamp` from `Client.Positions` (drift ⇒ `PositionMismatch`).

## Other pieces

| API | |
|---|---|
| `Client.Meta / Pairs / Positions / SuggestNonce / NonceUsed / Trading` | tx-builder + data REST reads |
| `Client.BuildIntent(ctx, kind, body)` | server-built intent (`/v2/intents/*`), verified locally before signing |
| `BatchedMarket.Status / Wait` | replay persisted events by `afterSeq` |
| `Client.StreamPairData(ctx, fn)` | Socket.IO `RES:DATA`; re-snapshots on every (re)connect, deep-merges diffs, reconnects with backoff |
| `Client.StreamPrices(ctx, feedIDs, fn)` | Lazer price SSE (`feed-v3.../v1/stream`). `PriceUpdate.Price` is an exact `Dec`, usable directly as `OpenPrice`. `PriceCache.Fresh(feed, maxAge)` guards against stale prices |
| `Client.StreamOrderEvents(ctx, trader, fn)` | Pusher `events-{trader}`: `OrderPickedUpForExecution` / `OrderFilled` / `OrderCanceled`. Payload is raw JSON (schema undocumented) |

`go run ./cmd/example {pairs|stream|prices|orders|positions|open}` — `open` is a dry run unless you pass `-submit`.

## What was verified, and how

* **EIP-712 types, digest and abi encoding** — `golden_test.go` replays real `/v2/intents/*` responses
  (testdata/) through the local builder for all six intent kinds; message, digest and `encodedIntent` match
  byte for byte. Re-capture the vectors if Veranta changes the contract schemas.
* **Socket.IO stream** — tested against a fake Engine.IO v4 server (ping/pong, join, diff merge, reconnect) and
  smoke-tested live against `data.veranta.xyz`.
* **Lazer price stream** — smoke-tested live on mainnet (ticks ~300ms old); parser tested on a captured payload.
* **Pusher order events** — protocol tested against a fake server and smoke-tested live on **testnet**
  (connect + subscribe). No real fill has been observed, so payload fields are unverified.
* **REST reads** — exercised live (meta, pairs, nonce, positions, snapshot).
* **NOT tested live: order submission** (`/market/execute-batched` SSE and `/tracking-id/.../status`) — that
  needs a funded, approved account. It is written to the documented wire format and tested against a fake
  server only. Try it on testnet first. In particular, the SSE `data:` line is assumed to be the bare payload
  JSON listed in the docs; `Event.Data` keeps the raw bytes if that turns out otherwise.

## Order events on mainnet need a Pusher key

Veranta's docs say the key comes from "the network profile", which is not documented. Both published SDKs
(`veranta-sdk` on npm 0.3.2 and PyPI 2.2.1) ship a key (`f86bc7e9919fc938694a`, cluster `mt1`) for the
**testnet** profile only; the mainnet profile has none. `Testnet` here has that key built in; for mainnet call
`veranta.WithPusher(key, cluster)` once you have it from Veranta, or `StreamOrderEvents` returns
`ErrNoPusherKey`. For market orders you don't need it: the batched-market SSE stream already reports the full
lifecycle.

## Limit orders (not implemented — different mechanism)

They exist, but they are not an order book: the docs describe them as trigger orders that rest on-chain and are
filled by keepers/the operator against the oracle price (the counterparty is presumably the LP vault; the docs
never say so). They are also **not EIP-712 intents**: `POST /v2/trade/open` (`orderType: limit|stop_limit`),
`/v2/limit/update` and `/v2/limit/cancel` return an *unsigned transaction* you sign and broadcast yourself
(own RPC) or relay via `/v2/relay` (EIP-7702, gasless). That needs an RPC/transaction-signing layer this client
does not have. `Client.Positions` already lists pending limit orders (`Orders`).

## Not implemented (no public spec found)

TP/SL, TWAP, referral/delegate intents, the EIP-7702 relayer path, Hermes. The testnet data host
(`testnet-data.veranta.xyz`) is inferred; override `Network` fields if it differs.

## Gotchas baked in

* uint values are `*big.Int`/decimal strings, never float64. `Dec` keeps human amounts exact (truncates
  below 1e-6 USDC / 1e-10 for prices).
* Deadlines are unix **milliseconds**; signature `v` must be 27/28 (go-ethereum emits 0/1 — handled).
* `positionSizeUSDC` in the API is the *collateral*, not the leveraged size.
* The EIP-712 domain name is still `"AvantisTrading"`; it is read from `/v2/meta`, not hard-coded.

## Latency notes

* Call `Client.Warm(ctx)` at startup and every ~30s: a cold connection costs DNS+TCP+TLS (~3 round trips); the
  default transport here keeps 64 idle connections per host (Go's stock default is 2).
* Fills happen at the operator's oracle price, not your reference price; slippage decides between a fill and
  `MarketOrderCanceled`. Keep reference prices fresh (`PriceCache.Fresh`).
* Don't poll `/v2/positions` to learn a position's `timestamp` before closing; the fill events already carry the
  new `t.timestamp` (`OrderExecuted.T`, `PositionIncreased.T`). Track state locally.
