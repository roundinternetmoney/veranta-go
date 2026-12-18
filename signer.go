package veranta

import (
	"crypto/ecdsa"
	"errors"
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
)

// Signer signs 32-byte EIP-712 digests. Implement it to plug in an HSM/KMS; the signature must be
// 65 bytes r||s||v. (SignIntent normalises v to 27/28 for you.)
type Signer interface {
	Address() common.Address
	SignDigest(digest []byte) ([]byte, error)
}

// PrivateKeySigner signs with an in-memory secp256k1 key. The key may be the trader's wallet key or a
// registered delegate (API) key; delegates can trade but not withdraw.
type PrivateKeySigner struct {
	key  *ecdsa.PrivateKey
	addr common.Address
}

// NewPrivateKeySigner parses a hex private key (with or without 0x).
func NewPrivateKeySigner(hexKey string) (*PrivateKeySigner, error) {
	k, err := crypto.HexToECDSA(strings.TrimPrefix(strings.TrimSpace(hexKey), "0x"))
	if err != nil {
		return nil, fmt.Errorf("veranta: invalid private key: %w", err)
	}
	return &PrivateKeySigner{key: k, addr: crypto.PubkeyToAddress(k.PublicKey)}, nil
}

func (s *PrivateKeySigner) Address() common.Address { return s.addr }

func (s *PrivateKeySigner) SignDigest(digest []byte) ([]byte, error) {
	return crypto.Sign(digest, s.key)
}

// SignedIntent is an intent plus its 65-byte r||s||v signature (v in {27,28}).
type SignedIntent struct {
	Intent    *Intent
	Signature []byte
	Signer    common.Address
}

// SignIntent verifies the intent's digest and encoding locally and signs it. For server-built intents this is
// the "recompute the hash before signing" check the docs require; a mismatch returns *DigestMismatchError and
// nothing is signed.
func SignIntent(s Signer, in *Intent) (*SignedIntent, error) {
	if err := in.Verify(); err != nil {
		return nil, err
	}
	if err := in.ensureOrderType(); err != nil {
		return nil, err
	}
	sig, err := s.SignDigest(in.Digest.Bytes())
	if err != nil {
		return nil, fmt.Errorf("veranta: signing: %w", err)
	}
	if len(sig) != 65 {
		return nil, errors.New("veranta: signer returned a signature that is not 65 bytes")
	}
	if sig[64] < 27 { // go-ethereum returns recovery id 0/1; the contract requires 27/28
		sig[64] += 27
	}
	return &SignedIntent{Intent: in, Signature: sig, Signer: s.Address()}, nil
}

// ExecuteRequest is the body of POST /market/execute-batched. The EIP-7702 field is omitted (fast path).
func (si *SignedIntent) ExecuteRequest() ExecuteRequest {
	req := ExecuteRequest{OrderType: si.Intent.OrderType}
	req.ERC712.UserIntent = hexutil.Encode(si.Intent.EncodedIntent)
	req.ERC712.UserSignature = hexutil.Encode(si.Signature)
	return req
}
