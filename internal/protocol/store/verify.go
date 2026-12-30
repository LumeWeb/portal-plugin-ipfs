package store

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal/core"
)

// ErrInvalidBlock is the sentinel for blocks that fail ingest-time verification:
// wrong bytes for their CID, a malformed multihash, or a hash algorithm the
// registry does not support. Unregistered algorithms are rejected so unverified
// bytes never pass.
var ErrInvalidBlock = errors.New("invalid block")

// ErrDegradedBlock is the sentinel for serve-path verification failures: bytes
// fetched for a CID failed verification, so the block was marked degraded and
// serving is refused.
var ErrDegradedBlock = errors.New("degraded block")

// InvalidBlockError reports why a block's bytes do not match its CID. It is
// collected by the block queue (metric + reporting) and never reaches storage,
// metadata, pins, or serving.
type InvalidBlockError struct {
	Cid       cid.Cid
	Algorithm uint64
	Expected  string // expected digest, hex (mismatch cases only)
	Actual    string // computed digest, hex (mismatch cases only)
	Reason    string // non-mismatch failure description (unregistered algorithm, malformed multihash, verifier error)
}

func (e *InvalidBlockError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("block %s: %s", e.Cid, e.Reason)
	}
	return fmt.Sprintf("block %s: hash mismatch (expected %s, got %s)", e.Cid, e.Expected, e.Actual)
}

// Is lets errors.Is match the ErrInvalidBlock sentinel through wrap chains.
func (e *InvalidBlockError) Is(target error) bool {
	return target == ErrInvalidBlock
}

// DegradedBlockError reports a serve-path verification failure and refuses to
// serve the block. It wraps the underlying verification error, so errors.Is
// matches both ErrDegradedBlock and ErrInvalidBlock.
type DegradedBlockError struct {
	Cid cid.Cid
	Err error // underlying verification failure (typically *InvalidBlockError)
}

func (e *DegradedBlockError) Error() string {
	return fmt.Sprintf("block %s degraded: %v", e.Cid, e.Err)
}

// Is lets errors.Is match the ErrDegradedBlock sentinel.
func (e *DegradedBlockError) Is(target error) bool {
	return target == ErrDegradedBlock
}

// Unwrap exposes the underlying verification error so errors.Is/As reach
// InvalidBlockError and its fields through the wrap chain.
func (e *DegradedBlockError) Unwrap() error {
	return e.Err
}

// VerifyCidData verifies data against CID c using the plugin's registered hash
// algorithms. The registry is consulted by algorithm code; an algorithm that is
// missing from the registry or registered without a verifier fails closed.
func VerifyCidData(c cid.Cid, data []byte) error {
	decoded, err := mh.Decode(c.Hash())
	if err != nil {
		return &InvalidBlockError{
			Cid:       c,
			Algorithm: c.Prefix().MhType,
			Reason:    fmt.Sprintf("malformed multihash: %v", err),
		}
	}

	newVerifier, ok := lookupVerifier(decoded.Code)
	if !ok {
		return &InvalidBlockError{
			Cid:       c,
			Algorithm: decoded.Code,
			Reason:    fmt.Sprintf("hash algorithm %d is not registered for verification", decoded.Code),
		}
	}

	sh := internal.NewIPFSHash(c)
	h, err := newVerifier(sh, sh.Proof())
	if err != nil {
		return &InvalidBlockError{
			Cid:       c,
			Algorithm: decoded.Code,
			Reason:    fmt.Sprintf("failed to create verifier: %v", err),
		}
	}

	h.Write(data)
	computed := h.Sum(nil)

	if !bytes.Equal(decoded.Digest, computed) {
		return &InvalidBlockError{
			Cid:       c,
			Algorithm: decoded.Code,
			Expected:  hex.EncodeToString(decoded.Digest),
			Actual:    hex.EncodeToString(computed),
		}
	}
	return nil
}

// VerifyBlock verifies a block's raw data against its CID. Put calls this before
// any storage call so unverified bytes are never stored, queued, or served.
func VerifyBlock(b blocks.Block) error {
	return VerifyCidData(b.Cid(), b.RawData())
}

// lookupVerifier returns the registered verifier factory for a hash algorithm
// code, or false when the algorithm is not registered (fail closed).
func lookupVerifier(code uint64) (func(core.StorageHash, []byte) (hash.Hash, error), bool) {
	for _, algo := range core.GetHashRegistry().GetProtocolAlgorithms(internal.ProtocolName) {
		if algo.Type == code && algo.NewVerifier != nil {
			return algo.NewVerifier, true
		}
	}
	return nil, false
}
