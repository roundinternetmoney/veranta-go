// Package veranta is a Go client for the Veranta perp DEX.
//
// It covers:
//
//   - the tx-builder REST API (meta, pairs, nonce, positions, server-side intent builders),
//   - a local ("fast path") EIP-712 intent builder + signer for market open / close / increase,
//   - the batched-market REST+SSE service that executes those signed intents,
//   - the pair-data Socket.IO stream (live pair catalog diffs).
//
// Not covered (no public spec for them): limit orders, TP/SL, TWAP, referral/delegate intents,
// the Lazer price stream and the Pusher order-event stream. See README.md.
package veranta

// Network bundles every base URL the client talks to.
type Network struct {
	Name    string
	ChainID int64

	// TxBuilderURL serves /v2/meta, /v2/pairs, /v2/nonce, /v2/positions, /v2/intents/*.
	TxBuilderURL string
	// BatchedMarketURL serves POST /market/execute-batched and GET /tracking-id/{id}/status.
	BatchedMarketURL string
	// DataURL serves the pair snapshot GET /v2/trading.
	DataURL string
	// DataSocketURL is the Socket.IO origin (NOT including a path) and DataSocketPath its Engine.IO path.
	DataSocketURL  string
	DataSocketPath string

	// FeedURL serves the Lazer price stream: GET {FeedURL}/v1/stream?price_feed_ids=1,2 (SSE, no auth).
	FeedURL string

	// PusherKey/PusherCluster configure the order-event stream (Pusher public channels, no auth). Veranta's
	// own SDKs only ship a key for TESTNET; for mainnet you must supply the key yourself (WithPusher).
	PusherKey     string
	PusherCluster string // default "us2" when empty
	// PusherURL optionally overrides the websocket base (default wss://ws-{cluster}.pusher.com); for tests.
	PusherURL string
}

// Mainnet is Veranta on Base (chain id 8453).
var Mainnet = Network{
	Name:             "mainnet",
	ChainID:          8453,
	TxBuilderURL:     "https://tx-builder.veranta.xyz",
	BatchedMarketURL: "https://prod-api.veranta.xyz/batched-market",
	DataURL:          "https://data.veranta.xyz",
	DataSocketURL:    "https://data.veranta.xyz",
	DataSocketPath:   "/socket.io",
	FeedURL:          "https://feed-v3.veranta.xyz",
}

// Testnet is the Base-fork staging environment. The testnet data host is inferred from the
// docs ("same service, testnet host"); override fields if it differs.
var Testnet = Network{
	Name:             "testnet",
	ChainID:          8453,
	TxBuilderURL:     "https://tx-builder-testnet.veranta.xyz",
	BatchedMarketURL: "https://staging-api.veranta.xyz/batched-market",
	DataURL:          "https://testnet-data.veranta.xyz",
	DataSocketURL:    "https://testnet-data.veranta.xyz",
	DataSocketPath:   "/socket.io",
	FeedURL:          "https://feed-v3-testnet.veranta.xyz",
	PusherKey:        "f86bc7e9919fc938694a", // public client key from Veranta's published SDK testnet profile
	PusherCluster:    "mt1",
}
