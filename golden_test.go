package veranta

import (
	"encoding/json"
	"math/big"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

// Golden vectors in testdata/ are real responses from POST tx-builder /v2/intents/* with fixed nonce,
// deadline and prices. The local builder must reproduce the server's message, EIP-712 digest and abi
// encoding byte for byte.

var (
	goldenTrader   = common.HexToAddress("0x000000000000000000000000000000000000dEaD")
	goldenDomain   = Domain{Name: "AvantisTrading", Version: "1", ChainID: 8453, VerifyingContract: common.HexToAddress("0x44914408af82bC9983bbb330e3578E1105e11d4e")}
	goldenDeadline = time.UnixMilli(1900000000000)
)

func loadGolden(t *testing.T, name string) *Intent {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		OK   bool    `json:"ok"`
		Data *Intent `json:"data"`
	}
	if err := json.Unmarshal(b, &env); err != nil || !env.OK {
		t.Fatalf("bad golden %s: %v", name, err)
	}
	return env.Data
}

func common0(nonce int64) Common {
	return Common{Trader: goldenTrader, PairIndex: 0, Nonce: big.NewInt(nonce), Deadline: goldenDeadline}
}

func TestLocalBuilderMatchesServer(t *testing.T) {
	b := NewIntentBuilder(goldenDomain)
	open := OpenParams{Common: common0(12345), Long: false, CollateralUSDC: "123.45", Leverage: "7.5",
		OpenPrice: "2107.4319518", SlippagePercent: "0.3", TakeProfit: "1500.5", StopLoss: "2600"}
	openCoin := OpenCoinParams{
		OpenParams: OpenParams{Common: common0(777), Long: true, CollateralUSDC: "100", Leverage: "10",
			OpenPrice: "2107.4319518", SlippagePercent: "0.3"},
		CoinExposure: "0.5", MinLeverage: "2", MaxLeverage: "20"}
	inc := IncreaseParams{Common: common0(101), TradeIndex: 3, AdditionalCollateralUSDC: "50", Leverage: "10",
		OpenPrice: "2107.43", SlippagePercent: "0.5"}
	incCoin := IncreaseCoinParams{IncreaseParams: inc, CoinExposure: "0.5", MinLeverage: "1", MaxLeverage: "50"}
	incCoin.Nonce = big.NewInt(102)

	cases := []struct {
		file  string
		build func() (*Intent, error)
		order AggregatorOrderType
	}{
		{"open", func() (*Intent, error) { return b.OpenTrade(open) }, MarketOpen},
		{"open-coin", func() (*Intent, error) { return b.OpenTradeCoin(openCoin) }, MarketOpenWithCoinExposure},
		{"close", func() (*Intent, error) {
			return b.CloseTrade(CloseParams{Common: common0(99), TradeIndex: 3, OpenTimestamp: 1700000000, CollateralUSDC: "55.5", ExpectedPrice: "2100.25"})
		}, MarketClose},
		{"close-coin", func() (*Intent, error) {
			return b.CloseTradeCoin(CloseCoinParams{Common: common0(100), TradeIndex: 3, OpenTimestamp: 1700000000, CoinExposure: "0.25", ExpectedPrice: "2100.25"})
		}, MarketCloseWithCoinExposure},
		{"increase", func() (*Intent, error) { return b.IncreasePosition(inc) }, IncreaseSize},
		{"increase-coin", func() (*Intent, error) { return b.IncreasePositionCoin(incCoin) }, IncreaseSizeWithCoinExposure},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			want := loadGolden(t, tc.file)
			got, err := tc.build()
			if err != nil {
				t.Fatal(err)
			}
			if got.PrimaryType != want.PrimaryType {
				t.Fatalf("primaryType %s != %s", got.PrimaryType, want.PrimaryType)
			}
			if !reflect.DeepEqual(got.Types, want.Types) {
				t.Errorf("types differ:\n got %v\nwant %v", got.Types, want.Types)
			}
			if err := want.normalize(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Message, want.Message) {
				t.Errorf("message differs:\n got %v\nwant %v", got.Message, want.Message)
			}
			if got.Digest != want.Digest {
				t.Errorf("digest %s != server %s", got.Digest, want.Digest)
			}
			if string(got.EncodedIntent) != string(want.EncodedIntent) {
				t.Errorf("encodedIntent differs:\n got %x\nwant %x", []byte(got.EncodedIntent), []byte(want.EncodedIntent))
			}
			if got.OrderType != tc.order {
				t.Errorf("orderType %d != %d", got.OrderType, tc.order)
			}
		})
	}
}

// The generic path used for server-built intents: decode, recompute, compare.
func TestVerifyServerIntents(t *testing.T) {
	for _, f := range []string{"open", "open-coin", "close", "close-coin", "increase", "increase-coin"} {
		in := loadGolden(t, f)
		if err := in.Verify(); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

func TestVerifyDetectsTampering(t *testing.T) {
	in := loadGolden(t, "open")
	in.Message["_slippageP"] = "99"
	var dm *DigestMismatchError
	err := in.Verify()
	if err == nil {
		t.Fatal("expected mismatch")
	}
	if e, ok := err.(*DigestMismatchError); !ok {
		t.Fatalf("wrong error type %T", err)
	} else {
		dm = e
	}
	if dm.What != "digest" {
		t.Errorf("what=%s", dm.What)
	}
	// and a signer must refuse to sign it
	s, _ := NewPrivateKeySigner("4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318")
	if _, err := SignIntent(s, in); err == nil {
		t.Fatal("SignIntent signed a tampered intent")
	}
}

func TestSignatureShape(t *testing.T) {
	in := loadGolden(t, "close")
	s, err := NewPrivateKeySigner("0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318")
	if err != nil {
		t.Fatal(err)
	}
	si, err := SignIntent(s, in)
	if err != nil {
		t.Fatal(err)
	}
	if len(si.Signature) != 65 || (si.Signature[64] != 27 && si.Signature[64] != 28) {
		t.Fatalf("bad signature v: %x", si.Signature)
	}
	// ecrecover must give the signer back
	rec := append([]byte{}, si.Signature...)
	rec[64] -= 27
	pub, err := ecrecover(in.Digest.Bytes(), rec)
	if err != nil || pub != s.Address() {
		t.Fatalf("recovered %s want %s (%v)", pub, s.Address(), err)
	}
	req := si.ExecuteRequest()
	if req.OrderType != MarketClose || len(req.ERC712.UserSignature) != 2+130 {
		t.Fatalf("bad request %+v", req)
	}
}

func TestScale(t *testing.T) {
	for in, want := range map[string]string{"100": "100000000", "0.3": "300000", "123.45": "123450000", "0.0000019": "1", "1e2": "100000000"} {
		got, err := Dec(in).Scale(6)
		if err != nil || got.String() != want {
			t.Errorf("Scale(%s)=%v,%v want %s", in, got, err, want)
		}
	}
	if _, err := Dec("-1").Scale(6); err == nil {
		t.Error("negative accepted")
	}
	if _, err := Dec("abc").Scale(6); err == nil {
		t.Error("garbage accepted")
	}
	if got, _ := DecF(2107.4319518).Scale(10); got.String() != "21074319518000" {
		t.Errorf("DecF scale = %s", got)
	}
}

func TestMissingRequiredField(t *testing.T) {
	b := NewIntentBuilder(goldenDomain)
	if _, err := b.OpenTrade(OpenParams{Common: common0(1), Long: true, Leverage: "10", OpenPrice: "1"}); err == nil {
		t.Fatal("expected error for missing collateral")
	}
}
