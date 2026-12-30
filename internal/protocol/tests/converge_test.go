package tests

import (
	"context"
	"errors"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol"
	testutil "go.lumeweb.com/portal-plugin-ipfs/internal/testing/util"
	"go.lumeweb.com/portal/core"
	coreTesting "go.lumeweb.com/portal/core/testing"
	"go.lumeweb.com/portal/core/testing/mocks"
)

// convergeUserID is the pinning user identity used across convergence tests.
const convergeUserID uint = 42

// convergeImportCall records one StorageService.ImportObject call so tests can
// assert the exact hash and protocol the helper converged with.
type convergeImportCall struct {
	userID   uint
	protocol core.StorageProtocol
	hash     core.StorageHash
}

// newConvergeMocks builds the generated mocks for RenterService, StorageService
// and StorageProtocol. EncodeFileName mirrors production encoding (B58 of the
// multihash), which is what renter_objects.object_key stores.
func newConvergeMocks(t *testing.T) (*mocks.MockRenterService, *mocks.MockStorageService, *mocks.MockStorageProtocol) {
	renter := mocks.NewMockRenterService(t)
	storage := mocks.NewMockStorageService(t)
	protoMock := mocks.NewMockStorageProtocol(t)
	protoMock.EXPECT().EncodeFileName(mock.Anything).RunAndReturn(func(h core.StorageHash) string {
		return h.Multihash().B58String()
	}).Maybe()
	return renter, storage, protoMock
}

// convergeTestOptions wires the renter and storage mocks into a test context so
// ConvergePinnedBlocks resolves them through the service registry.
func convergeTestOptions(renter *mocks.MockRenterService, storage *mocks.MockStorageService) []coreTesting.TestContextBuilderOption {
	return []coreTesting.TestContextBuilderOption{
		coreTesting.WithMockService(core.RENTER_SERVICE, func(_ coreTesting.TB, _ coreTesting.TestContext) any {
			return renter
		}),
		coreTesting.WithMockService(core.STORAGE_SERVICE, func(_ coreTesting.TB, _ coreTesting.TestContext) any {
			return storage
		}),
	}
}

// TestConvergePinnedBlocks_SpaceExistsSkipsImport covers case (a): when the
// object is already pinned in the user's space, ImportObject must not run.
func TestConvergePinnedBlocks_SpaceExistsSkipsImport(t *testing.T) {
	c := testutil.GenerateTestCID(t, "converge-exists")
	hash := internal.NewIPFSHash(c)
	objectKey := []byte(hash.Multihash().B58String())

	renter, storage, protoMock := newConvergeMocks(t)
	renter.EXPECT().SpaceObjectExists(mock.Anything, convergeUserID, internal.ProtocolName, objectKey).
		Return(true, nil).Times(1)
	// No ImportObject expectation is set: any call would fail the mock.

	coreTesting.RunTestCaseWithDB(t, func(_ coreTesting.TB, ctx coreTesting.TestContext) {
		require.NoError(t, protocol.ConvergePinnedBlocks(ctx, protoMock, convergeUserID, []cid.Cid{c}))
	}, convergeTestOptions(renter, storage)...)
}

// TestConvergePinnedBlocks_SpaceMissingImportsOnce covers case (b): a missing
// space object is imported exactly once with the correct hash and protocol.
func TestConvergePinnedBlocks_SpaceMissingImportsOnce(t *testing.T) {
	c := testutil.GenerateTestCID(t, "converge-missing")
	hash := internal.NewIPFSHash(c)
	objectKey := []byte(hash.Multihash().B58String())

	renter, storage, protoMock := newConvergeMocks(t)
	renter.EXPECT().SpaceObjectExists(mock.Anything, convergeUserID, internal.ProtocolName, objectKey).
		Return(false, nil).Times(1)

	var imports []convergeImportCall
	storage.EXPECT().ImportObject(mock.Anything, convergeUserID, protoMock, mock.Anything).
		RunAndReturn(func(_ context.Context, userID uint, p core.StorageProtocol, h core.StorageHash) error {
			imports = append(imports, convergeImportCall{userID: userID, protocol: p, hash: h})
			return nil
		}).Times(1)

	coreTesting.RunTestCaseWithDB(t, func(_ coreTesting.TB, ctx coreTesting.TestContext) {
		require.NoError(t, protocol.ConvergePinnedBlocks(ctx, protoMock, convergeUserID, []cid.Cid{c}))
	}, convergeTestOptions(renter, storage)...)

	require.Len(t, imports, 1, "exactly one import must have been recorded")
	require.Equal(t, convergeUserID, imports[0].userID)
	require.Same(t, protoMock, imports[0].protocol)
	require.Equal(t, hash.Multihash().B58String(), imports[0].hash.Multihash().B58String())
}

// TestConvergePinnedBlocks_ProbeErrorSkipsImport covers case (c): a non-nil
// SpaceObjectExists error is an infrastructure failure. The block's membership
// is unknown, so it must be skipped — never imported.
func TestConvergePinnedBlocks_ProbeErrorSkipsImport(t *testing.T) {
	c := testutil.GenerateTestCID(t, "converge-probe-error")
	hash := internal.NewIPFSHash(c)
	objectKey := []byte(hash.Multihash().B58String())

	renter, storage, protoMock := newConvergeMocks(t)
	renter.EXPECT().SpaceObjectExists(mock.Anything, convergeUserID, internal.ProtocolName, objectKey).
		Return(false, errors.New("ledger lookup failed")).Times(1)
	// No ImportObject expectation: an import here would mean the probe error
	// was treated as "absent" instead of "unknown".

	coreTesting.RunTestCaseWithDB(t, func(_ coreTesting.TB, ctx coreTesting.TestContext) {
		require.NoError(t, protocol.ConvergePinnedBlocks(ctx, protoMock, convergeUserID, []cid.Cid{c}))
	}, convergeTestOptions(renter, storage)...)
}

// TestConvergePinnedBlocks_NotImportableIsSwallowed covers case (d): an
// ErrKeyRenterObjectNotImportable from ImportObject is a benign skip — the
// helper returns nil and does not panic.
func TestConvergePinnedBlocks_NotImportableIsSwallowed(t *testing.T) {
	c := testutil.GenerateTestCID(t, "converge-not-importable")
	hash := internal.NewIPFSHash(c)
	objectKey := []byte(hash.Multihash().B58String())

	renter, storage, protoMock := newConvergeMocks(t)
	renter.EXPECT().SpaceObjectExists(mock.Anything, convergeUserID, internal.ProtocolName, objectKey).
		Return(false, nil).Times(1)
	storage.EXPECT().ImportObject(mock.Anything, convergeUserID, protoMock, mock.Anything).
		Return(core.NewRenterError(core.ErrKeyRenterObjectNotImportable, nil)).Times(1)

	coreTesting.RunTestCaseWithDB(t, func(_ coreTesting.TB, ctx coreTesting.TestContext) {
		require.NoError(t, protocol.ConvergePinnedBlocks(ctx, protoMock, convergeUserID, []cid.Cid{c}))
	}, convergeTestOptions(renter, storage)...)
}

// TestConvergePinnedBlocks_MixedSpaceStateImportsOnlyMissing verifies the loop
// skips space members and converges only the missing block.
func TestConvergePinnedBlocks_MixedSpaceStateImportsOnlyMissing(t *testing.T) {
	missingCid := testutil.GenerateTestCID(t, "converge-mixed-missing")
	existingCid := testutil.GenerateTestCID(t, "converge-mixed-existing")
	missingHash := internal.NewIPFSHash(missingCid)
	existingKey := []byte(internal.NewIPFSHash(existingCid).Multihash().B58String())

	renter, storage, protoMock := newConvergeMocks(t)
	renter.EXPECT().SpaceObjectExists(mock.Anything, convergeUserID, internal.ProtocolName, existingKey).
		Return(true, nil).Times(1)
	renter.EXPECT().SpaceObjectExists(mock.Anything, convergeUserID, internal.ProtocolName, mock.Anything).
		Return(false, nil).Times(1)

	var imports []convergeImportCall
	storage.EXPECT().ImportObject(mock.Anything, convergeUserID, protoMock, mock.Anything).
		RunAndReturn(func(_ context.Context, userID uint, p core.StorageProtocol, h core.StorageHash) error {
			imports = append(imports, convergeImportCall{userID: userID, protocol: p, hash: h})
			return nil
		}).Times(1)

	coreTesting.RunTestCaseWithDB(t, func(_ coreTesting.TB, ctx coreTesting.TestContext) {
		require.NoError(t, protocol.ConvergePinnedBlocks(ctx, protoMock, convergeUserID, []cid.Cid{missingCid, existingCid}))
	}, convergeTestOptions(renter, storage)...)

	require.Len(t, imports, 1, "only the missing block must be imported")
	require.Equal(t, missingHash.Multihash().B58String(), imports[0].hash.Multihash().B58String())
}

// TestConvergePinnedBlocks_PlainContextIsBestEffort verifies that a context
// without the core service registry is skipped instead of failing or panicking.
func TestConvergePinnedBlocks_PlainContextIsBestEffort(t *testing.T) {
	_, _, protoMock := newConvergeMocks(t)
	c := testutil.GenerateTestCID(t, "converge-plain-context")

	require.NoError(t, protocol.ConvergePinnedBlocks(context.Background(), protoMock, convergeUserID, []cid.Cid{c}))
}
