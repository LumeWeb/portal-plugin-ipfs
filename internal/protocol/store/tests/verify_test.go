package tests

import (
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	coreTesting "go.lumeweb.com/portal/core/testing"
)

// registeredAlgorithms lists the hash algorithms the plugin registers verifiers
// for (internal.RegisterHashes).
var registeredAlgorithms = []uint64{
	multihash.SHA2_256,
	multihash.SHA1,
	multihash.Names["blake2b-256"],
	multihash.SHA3_256,
}

// TestVerifyCidData_AllRegisteredAlgorithms verifies that every registered
// algorithm accepts correct bytes and rejects wrong bytes.
func TestVerifyCidData_AllRegisteredAlgorithms(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, _ coreTesting.TestContext) {
		for _, algo := range registeredAlgorithms {
			data := []byte("verify-me")
			mh, err := multihash.Sum(data, algo, -1)
			require.NoError(tb, err)
			c := cid.NewCidV1(cid.Raw, mh)

			assert.NoError(tb, store.VerifyCidData(c, data), "algorithm %#x should verify", algo)
			assert.ErrorIs(tb, store.VerifyCidData(c, []byte("wrong-bytes")), store.ErrInvalidBlock,
				"algorithm %#x should reject wrong bytes", algo)
		}
	}, ipfsTestConfig)
}

// TestVerifyCidData_UnregisteredAlgorithmFailsClosed verifies that a valid IPFS
// hash outside the plugin's registry is rejected: unverified bytes never pass —
// the registry gates which hash algorithms are admitted.
func TestVerifyCidData_UnregisteredAlgorithmFailsClosed(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, _ coreTesting.TestContext) {
		data := []byte("sha512-data")
		mh, err := multihash.Sum(data, multihash.SHA2_512, -1)
		require.NoError(tb, err)
		c := cid.NewCidV1(cid.Raw, mh)

		err = store.VerifyCidData(c, data)
		assert.ErrorIs(tb, err, store.ErrInvalidBlock)
		assert.Contains(tb, err.Error(), "not registered")
	}, ipfsTestConfig)
}

// TestVerifyCidData_MalformedMultihash verifies that a CID whose multihash is
// malformed (digest-length prefix inconsistent with the payload) is rejected.
func TestVerifyCidData_MalformedMultihash(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, _ coreTesting.TestContext) {
		// Code 0x12 (SHA2-256), declared length 5, but no digest bytes follow.
		c := cid.NewCidV1(cid.Raw, multihash.Multihash{0x12, 0x05})

		err := store.VerifyCidData(c, []byte("data"))
		assert.ErrorIs(tb, err, store.ErrInvalidBlock)
		assert.Contains(tb, err.Error(), "malformed multihash")
	}, ipfsTestConfig)
}
