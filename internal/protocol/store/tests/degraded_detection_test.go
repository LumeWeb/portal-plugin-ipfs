package tests

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	blocks "github.com/ipfs/go-block-format"
	format "github.com/ipfs/go-ipld-format"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store/downloader"
	localMocks "go.lumeweb.com/portal-plugin-ipfs/internal/testing/mocks"
	quotaCore "go.lumeweb.com/portal-plugin-quota/core"
	"go.lumeweb.com/portal/core"
	coreTesting "go.lumeweb.com/portal/core/testing"
	"go.lumeweb.com/portal/core/testing/mocks"
	coremodels "go.lumeweb.com/portal/db/models"
	"go.lumeweb.com/portal/event"
)

// pluginMetricValue reads the current value of a plugin-registered counter so
// tests can assert exact deltas without a testutil dependency.
func pluginMetricValue(tb testing.TB, name string) float64 {
	fams, err := core.PluginMetricsRegistry(internal.ProtocolName).Gather()
	require.NoError(tb, err)
	var total float64
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

// ensureTestMetricsRegistered re-registers the store counters into the live
// plugin registry: the test harness resets metrics registries between tests,
// dropping the init() registrations. Register errors are tolerated when the
// counter is already present.
func ensureTestMetricsRegistered(tb testing.TB) {
	reg := core.PluginMetricsRegistry(internal.ProtocolName)
	_ = reg.Register(store.DegradedBlocksTotal)
}

// stubQuotaService records calls to the two billing surfaces BlockStore.Get
// touches. Every other QuotaService method panics if reached (they are not).
type stubQuotaService struct {
	quotaCore.QuotaService
	groupAvailabilityCalls int64
	recordDownloadCalls    int64
}

func (s *stubQuotaService) CheckCIDGroupQuotaAvailability(_ context.Context, _ core.StorageHash, _ uint64, _ quotaCore.UsageType) (bool, error) {
	atomic.AddInt64(&s.groupAvailabilityCalls, 1)
	return true, nil
}

func (s *stubQuotaService) RecordDownload(_ context.Context, _, _ uint, _ uint64, _ string) error {
	atomic.AddInt64(&s.recordDownloadCalls, 1)
	return nil
}

// TestBlockStore_InternalReadZeroBilling asserts the billing contract on mocked
// hooks: an internal verification read under pc.IsQuotaCheckSkipped emits zero
// user download events and touches zero quota surfaces, while a user-facing read
// through the same BlockStore.Get path still bills (control).
func TestBlockStore_InternalReadZeroBilling(t *testing.T) {
	quotaOption := coreTesting.WithMockService(quotaCore.QUOTA_SERVICE,
		func(tb coreTesting.TB, ctx coreTesting.TestContext) any {
			return &stubQuotaService{}
		})

	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		var downloadEvents int64
		event.OnDownloadCompleted(ctx, func(_ context.Context, _ uint, _ uint64, _ string, _ *uint, _ *string, _ bool) error {
			atomic.AddInt64(&downloadEvents, 1)
			return nil
		})

		qs := core.GetService[quotaCore.QuotaService](ctx, quotaCore.QUOTA_SERVICE)
		require.NotNil(tb, qs, "quota service stub must be registered")
		quotaStub, ok := qs.(*stubQuotaService)
		require.True(tb, ok)
		uploadMock := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
		require.NotNil(tb, uploadMock, "upload service mock must be registered")

		mockMetadata := localMocks.NewMockMetadataStore(tb)
		mockDownloader := localMocks.NewMockBlockDownloader(tb)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "billing-audit data"
		testCid := generateCid(t, testData)
		expectedBlock := blocks.NewBlock([]byte(testData))
		size := uint64(len(testData))

		// --- Internal read (skip flag set): zero events, zero quota, zero attribution.
		rctx := pc.SkipQuotaCheckOption(context.Background(), true)
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(size, nil).Once()
		mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()

		block, err := bs.Get(rctx, testCid)
		require.NoError(tb, err)
		assert.Equal(tb, expectedBlock, block)
		assert.Equal(tb, int64(0), atomic.LoadInt64(&downloadEvents),
			"internal read must emit zero user download events")
		assert.Equal(tb, int64(0), atomic.LoadInt64(&quotaStub.groupAvailabilityCalls),
			"internal read must not run the group quota availability check")
		assert.Equal(tb, int64(0), atomic.LoadInt64(&quotaStub.recordDownloadCalls),
			"internal read must not record user download usage")
		uploadMock.AssertNotCalled(tb, "GetUpload", mock.Anything, mock.Anything, mock.Anything)

		// --- Control: user-facing read (no skip) bills through the same path.
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(size, nil).Once()
		mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()
		uploadMock.EXPECT().GetUpload(mock.Anything, internal.ProtocolName, mock.Anything).
			Return(&coremodels.Upload{ID: 7, UserID: 42}, nil).Once()

		block, err = bs.Get(context.Background(), testCid)
		require.NoError(tb, err)
		assert.NotNil(tb, block)
		assert.Equal(tb, int64(1), atomic.LoadInt64(&downloadEvents),
			"user-facing read must emit exactly one download event")
		assert.Equal(tb, int64(1), atomic.LoadInt64(&quotaStub.groupAvailabilityCalls),
			"user-facing read must run the group quota availability check")
	}, ipfsTestConfig, quotaOption)
}

// TestBlockStore_DegradedServeRefused seeds divergence end-to-end: a serve read
// returns wrong bytes for its CID, the block is marked degraded and counted, and
// further serving is refused as not-found without re-fetching.
func TestBlockStore_DegradedServeRefused(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		ensureTestMetricsRegistered(tb)
		mockMetadata := localMocks.NewMockMetadataStore(tb)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)
		require.NotNil(tb, mockStorage, "storage service mock must be registered")

		bd, err := downloader.NewBlockDownloader(ctx, mockMetadata, 1)
		require.NoError(tb, err)
		bs, err := store.NewBlockStore(ctx, bd, mockMetadata, nil)
		require.NoError(tb, err)

		canonical := "canonical verified bytes"
		diverged := "divergent wrong bytes"
		testCid := generateCid(t, canonical)
		size := uint64(len(canonical))

		degradedBefore := pluginMetricValue(tb, store.MetricDegradedBlocks)

		// Internal verification reads run under the skip flag (zero user billing).
		rctx := pc.SkipQuotaCheckOption(context.Background(), true)

		// Stored bytes diverge from the CID: the downloader marks the block
		// degraded (not-ready) and refuses to serve unverified bytes.
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(size, nil).Once()
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		mockStorage.EXPECT().DownloadObjectWithOptions(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(&mockReadCloser{Reader: strings.NewReader(diverged)}, nil).Once()
		mockMetadata.EXPECT().MarkBlockReady(testCid, false).Return(nil).Once()

		block, err := bs.Get(rctx, testCid)
		require.Error(tb, err)
		assert.Nil(tb, block)
		assert.ErrorIs(tb, err, store.ErrDegradedBlock)
		assert.ErrorIs(tb, err, store.ErrInvalidBlock)
		assert.Equal(tb, degradedBefore+1, pluginMetricValue(tb, store.MetricDegradedBlocks),
			"serve-path verification failure must count as a degraded block")

		// The degraded block left the verified-only canonical set (Has reflects
		// verified+ready), so serving is refused before any fetch; no bytes are
		// read again.
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(size, nil).Once()
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(format.ErrNotFound{Cid: testCid}).Once()

		block, err = bs.Get(rctx, testCid)
		require.Error(tb, err)
		assert.Nil(tb, block)
		var nf format.ErrNotFound
		require.True(tb, errors.As(err, &nf), "serve of a degraded block must be refused as not-found")
		mockStorage.AssertNumberOfCalls(tb, "DownloadObjectWithOptions", 1)
	}, ipfsTestConfig)
}

// TestBlockStore_HasVerifiedOnlyCanonicalSet: Has reflects the verified-only
// canonical set — a degraded (not-ready) block reports not-found, a
// verified+ready block reports found.
func TestBlockStore_HasVerifiedOnlyCanonicalSet(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		mockMetadata := localMocks.NewMockMetadataStore(tb)
		mockDownloader := localMocks.NewMockBlockDownloader(tb)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testCid := generateCid(t, "has-semantics data")

		// Degraded: BlockExists reports not-found for not-ready rows.
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(format.ErrNotFound{Cid: testCid}).Once()
		exists, err := bs.Has(context.Background(), testCid)
		require.NoError(tb, err)
		assert.False(tb, exists)

		// Verified + ready.
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		exists, err = bs.Has(context.Background(), testCid)
		require.NoError(tb, err)
		assert.True(tb, exists)
	}, ipfsTestConfig)
}
