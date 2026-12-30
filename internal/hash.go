package internal

import (
	"crypto/sha1"
	"crypto/sha256"
	"fmt"
	"hash"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"go.lumeweb.com/portal/core"
	"golang.org/x/crypto/blake2b"
	"golang.org/x/crypto/sha3"
)

func NewIPFSHash(c cid.Cid) core.StorageHash {
	return core.NewStorageHashFromMultihash(c.Hash(), c.Type(), nil)
}

func CIDFromHash(hash []byte, cidType uint64) (cid.Cid, error) {
	encode, err := mh.Cast(hash)
	if err != nil {
		return cid.Cid{}, err
	}

	return cid.NewCidV1(cidType, encode), nil
}
func CIDFromStorageHash(hash core.StorageHash) (cid.Cid, error) {
	return CIDFromHash(hash.Multihash(), hash.CIDType())
}

// Verifier constructors for the registered hash algorithms. Each produces a
// fresh streaming hasher; ingest verification (store.VerifyCidData) writes the
// block bytes and compares the digest against the CID.
func newSHA256Verifier(core.StorageHash, []byte) (hash.Hash, error) {
	return sha256.New(), nil
}

// newSHA1Verifier builds a SHA-1 hasher for legacy IPFS content. SHA-1 is kept
// only so pre-existing blocks still verify end-to-end; ingest verification here
// checks byte-integrity against the CID (the stored bytes hash to the declared
// digest), not collision resistance. SHA-1 admits chosen-prefix collisions, so it
// must not be relied on to resist forged content; new uploads default to SHA-256+.
func newSHA1Verifier(core.StorageHash, []byte) (hash.Hash, error) {
	return sha1.New(), nil
}

func newBlake2b256Verifier(core.StorageHash, []byte) (hash.Hash, error) {
	h, err := blake2b.New256(nil)
	if err != nil {
		return nil, fmt.Errorf("blake2b-256 verifier: %w", err)
	}
	return h, nil
}

func newSHA3_256Verifier(core.StorageHash, []byte) (hash.Hash, error) {
	return sha3.New256(), nil
}

func RegisterHashes() {
	hashAlgos := []struct {
		code        uint64
		priority    int
		newVerifier func(core.StorageHash, []byte) (hash.Hash, error)
	}{
		{mh.SHA2_256, 0, newSHA256Verifier},                 // Default IPFS hash
		{mh.SHA1, 1, newSHA1Verifier},                       // Legacy support
		{mh.Names["blake2b-256"], 0, newBlake2b256Verifier}, // Blake2b-256 (32-byte digest)
		{mh.SHA3_256, 0, newSHA3_256Verifier},               // SHA3-256
	}

	for _, algo := range hashAlgos {
		err := core.GetHashRegistry().RegisterHashAlgorithm(core.HashAlgorithm{
			Type:        algo.code,
			Name:        mh.Codes[algo.code],
			Priority:    algo.priority,
			Protocol:    ProtocolName,
			NewVerifier: algo.newVerifier,
		})
		if err != nil {
			panic(fmt.Sprintf("failed to register %s hash algorithm (code %d): %v", mh.Codes[algo.code], algo.code, err))
		}
	}
}
