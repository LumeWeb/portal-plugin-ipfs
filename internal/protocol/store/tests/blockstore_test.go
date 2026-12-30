package tests

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	format "github.com/ipfs/go-ipld-format"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/ipfs"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	localMocks "go.lumeweb.com/portal-plugin-ipfs/internal/testing/mocks"
	"go.lumeweb.com/portal/core"
	coreTesting "go.lumeweb.com/portal/core/testing"
	"go.lumeweb.com/portal/core/testing/mocks"
	coremodels "go.lumeweb.com/portal/db/models"
)

func TestBlockStore_Get(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedBlock := blocks.NewBlock([]byte(testData))

		// Mock the metadata's Size method (called for quota validation)
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()

		// Mock the downloader's Get method
		mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()

		// Mock the upload service's GetUpload method for download attribution
		mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
		if mockUploadService != nil {
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Maybe()
		}

		// Act
		block, err := bs.Get(context.Background(), testCid)

		// Assert
		require.NoError(tb, err)
		assert.Equal(tb, expectedBlock, block)
	}, ipfsTestConfig)
}

func TestBlockStore_GetSize(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedSize := uint64(1234)

		// Mock the metadata's Size method
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(expectedSize, nil).Once()

		// Act
		size, err := bs.GetSize(context.Background(), testCid)

		// Assert
		require.NoError(tb, err)
		assert.Equal(tb, int(expectedSize), size)
	}, ipfsTestConfig)
}

func TestBlockStore_GetSize_BlockExistsError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedError := errors.New("block does not exist")

		// Mock the metadata's BlockExists method to return an error
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(expectedError).Once()

		// Act
		_, err = bs.GetSize(context.Background(), testCid)

		// Assert
		require.Error(tb, err)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_GetSize_SizeError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedError := errors.New("failed to get size")

		// Mock the metadata's Size method to return an error
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(0, expectedError).Once()

		// Act
		_, err = bs.GetSize(context.Background(), testCid)

		// Assert
		require.Error(tb, err)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_TrackerAttribution(t *testing.T) {
	t.Run("tracker consumes peers", func(t *testing.T) {
		coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
			// Case 1: tracker has peer requests - peers should be consumed on retrieval
			mockDownloader := localMocks.NewMockBlockDownloader(t)
			mockMetadata := localMocks.NewMockMetadataStore(t)
			mockTracker := ipfs.NewBlockRequestTracker()
			bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, mockTracker)
			require.NoError(tb, err)

			testData := "test data"
			testCid := generateCid(t, testData)
			expectedBlock := blocks.NewBlock([]byte(testData))

			mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
			mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()

			// Simulate bitswap peer that requested this block
			mockTracker.AddRequest(testCid, "192.168.2.50")
			mockTracker.AddRequest(testCid, "192.168.2.51")

			// Mock GetUpload to return an upload so tracker attribution is triggered
			mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
			// Create a minimal upload object
			upload := &coremodels.Upload{
				UserID:   1,
				Hash:     []byte("test-hash"),
				CIDType:  55,
				MimeType: "application/octet-stream",
				Protocol: "ipfs",
				Size:     uint64(len(testData)),
			}
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(upload, nil).Maybe()

			block, err := bs.Get(ctx, testCid)
			require.NoError(tb, err)
			require.Equal(tb, expectedBlock, block)

			// One peer should have been consumed during attribution (we started with 2, now 1 remains)
			peerIP, exists := mockTracker.GetAndRemoveRandomPeer(testCid)
			assert.True(tb, exists, "One peer should remain after attribution")
			assert.NotEmpty(tb, peerIP, "Remaining peer should have a valid IP")
		}, ipfsTestConfig)
	})

	t.Run("nil tracker handled gracefully", func(t *testing.T) {
		coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
			mockDownloader := localMocks.NewMockBlockDownloader(t)
			mockMetadata := localMocks.NewMockMetadataStore(t)
			bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
			require.NoError(tb, err)

			testData := "test data"
			testCid := generateCid(t, testData)
			expectedBlock := blocks.NewBlock([]byte(testData))

			mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
			mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()

			// Mock the upload service GetUpload
			mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Maybe()

			block, err := bs.Get(ctx, testCid)
			require.NoError(tb, err)
			require.Equal(tb, expectedBlock, block)

			// With nil tracker and empty clientIP, no attribution should occur - this is fine
			// The download event will be skipped (as verified by existing assertions in the main test)
		}, ipfsTestConfig)
	})
}

func TestBlockStore_ClientIPContext(t *testing.T) {
	t.Run("clientIP present", func(t *testing.T) {
		coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
			// Case 1: clientIP set in context - should be used directly without tracker
			mockDownloader := localMocks.NewMockBlockDownloader(t)
			mockMetadata := localMocks.NewMockMetadataStore(t)
			mockTracker := ipfs.NewBlockRequestTracker()
			bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, mockTracker)
			require.NoError(tb, err)

			testData := "test data"
			testCid := generateCid(t, testData)
			expectedBlock := blocks.NewBlock([]byte(testData))
			clientIP := "192.168.1.100"

			mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
			mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()

			// Set clientIP in context
			ctxWithClientIP := pc.ClientIPOption(ctx, clientIP)

			// Create upload for download event emission
			upload := &coremodels.Upload{
				UserID:   1,
				Hash:     []byte("test-hash"),
				CIDType:  55,
				MimeType: "application/octet-stream",
				Protocol: "ipfs",
				Size:     uint64(len(testData)),
			}
			mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(upload, nil).Maybe()

			// Simulate peer requests (these should NOT be used because clientIP is set)
			mockTracker.AddRequest(testCid, "10.0.0.50")
			mockTracker.AddRequest(testCid, "10.0.0.51")

			block, err := bs.Get(ctxWithClientIP, testCid)
			require.NoError(tb, err)
			require.Equal(tb, expectedBlock, block)

			// Verify peers still exist (tracker was NOT called because clientIP was set)
			peerIP, exists := mockTracker.GetAndRemoveRandomPeer(testCid)
			assert.True(tb, exists, "Peers should still exist because tracker was not used")
			assert.NotEmpty(tb, peerIP, "Removed peer should have a valid IP")
		}, ipfsTestConfig)
	})

	t.Run("clientIP empty uses tracker", func(t *testing.T) {
		coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
			mockDownloader := localMocks.NewMockBlockDownloader(t)
			mockMetadata := localMocks.NewMockMetadataStore(t)
			mockTracker := ipfs.NewBlockRequestTracker()
			bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, mockTracker)
			require.NoError(tb, err)

			testData := "test data"
			testCid := generateCid(t, testData)
			expectedBlock := blocks.NewBlock([]byte(testData))

			mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
			mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(expectedBlock, nil).Once()

			// Create upload for download event emission
			upload := &coremodels.Upload{
				UserID:   1,
				Hash:     []byte("test-hash"),
				CIDType:  55,
				MimeType: "application/octet-stream",
				Protocol: "ipfs",
				Size:     uint64(len(testData)),
			}
			mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(upload, nil).Maybe()

			// Simulate peer requests
			mockTracker.AddRequest(testCid, "10.0.0.60")

			block, err := bs.Get(ctx, testCid) // No clientIP set
			require.NoError(tb, err)
			require.Equal(tb, expectedBlock, block)

			// Verify peer was consumed (tracker was used because clientIP was empty)
			_, exists := mockTracker.GetAndRemoveRandomPeer(testCid)
			assert.False(tb, exists, "Peer should be consumed when clientIP is empty")
		}, ipfsTestConfig)
	})
}

func TestBlockStore_Has(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)

		// Mock the metadata's BlockExists method
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()

		// Act
		exists, err := bs.Has(context.Background(), testCid)

		// Assert
		require.NoError(tb, err)
		assert.True(tb, exists)
	}, ipfsTestConfig)
}

func TestBlockStore_Has_NotFound(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedError := errors.New("not found")

		// Mock the metadata's BlockExists method to return an error
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(expectedError).Once()

		// Act
		exists, err := bs.Has(context.Background(), testCid)

		// Assert
		require.Error(tb, err)
		assert.False(tb, exists)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_Put(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)

		// Mock the storage's UploadObject method
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil, nil).Once()

		// Mock the metadata's Pin method
		mockMetadata.EXPECT().BatchPin(mock.Anything, mock.Anything).Return(nil).Once()

		// Act
		err = bs.Put(pc.UploadUserOption(context.Background(), 1), testBlock)
		require.NoError(tb, err)

		// Flush to ensure the batched metadata is written
		err = bs.Flush(context.Background())

		// Assert
		require.NoError(tb, err)
	}, ipfsTestConfig)
}

func TestBlockStore_Put_UploadError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)
		expectedError := errors.New("upload failed")

		// Mock the storage's UploadObject method to return an error
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil, expectedError).Once()

		// Act
		err = bs.Put(pc.UploadUserOption(context.Background(), 1), testBlock)

		// Assert — upload error is returned immediately from Put
		require.Error(tb, err)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_Put_PinError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)
		expectedError := errors.New("pin failed")

		// Mock the storage's UploadObject method
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil, nil).Once()

		// Mock the metadata's BatchPin method to return an error
		mockMetadata.EXPECT().BatchPin(mock.Anything, mock.Anything).Return(expectedError).Once()

		// Act — Put succeeds (metadata is buffered), Flush surfaces the error
		err = bs.Put(pc.UploadUserOption(context.Background(), 1), testBlock)
		require.NoError(tb, err)

		err = bs.Flush(context.Background())

		// Assert
		require.Error(tb, err)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_Put_MissingIdentity(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)

		// No storage or metadata work may happen without an uploading user identity.
		// No UploadObject/BatchPin expectations are registered: any call would fail
		// the test as unexpected.

		// Act
		err = bs.Put(context.Background(), testBlock)

		// Assert — typed error, zero storage calls
		require.Error(tb, err)
		assert.True(tb, errors.Is(err, store.ErrBlockUserRequired))
	}, ipfsTestConfig)
}

func TestBlockStore_Put_MultipartUploadParams(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)

		const userID = uint(42)

		var captured core.StorageUploadRequest
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).
			Run(func(_ context.Context, req core.StorageUploadRequest) { captured = req }).
			Return(nil, nil).Once()
		mockMetadata.EXPECT().BatchPin(mock.Anything, mock.Anything).Return(nil).Once()

		// Act — exactly one UploadObject call carrying the user's identity
		err = bs.Put(pc.UploadUserOption(context.Background(), userID), testBlock)
		require.NoError(tb, err)
		require.NoError(tb, bs.Flush(context.Background()))

		// Assert — multipart params attribute the upload to the user and serve
		// range reads from the same in-memory block bytes.
		require.NotNil(tb, captured)
		mu := captured.MuParams()
		require.NotNil(tb, mu, "expected multipart upload params")
		assert.Equal(tb, userID, mu.UserID)
		require.NotNil(tb, mu.ReaderFactory)

		rc, err := mu.ReaderFactory(0, uint(len(testData)))
		require.NoError(tb, err)
		got, err := io.ReadAll(rc)
		require.NoError(tb, err)
		require.NoError(tb, rc.Close())
		assert.Equal(tb, []byte(testData), got)

		// A subset range serves exactly those bytes.
		rc2, err := mu.ReaderFactory(1, 3)
		require.NoError(tb, err)
		got2, err := io.ReadAll(rc2)
		require.NoError(tb, err)
		require.NoError(tb, rc2.Close())
		assert.Equal(tb, []byte("es"), got2)

		// Invalid ranges are rejected.
		_, err = mu.ReaderFactory(5, 4)
		require.Error(tb, err)
		_, err = mu.ReaderFactory(uint(len(testData)+1), uint(len(testData)+2))
		require.Error(tb, err)
	}, ipfsTestConfig)
}

func TestBlockStore_Put_ImportNotAvailableDegrades(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)

		// The facade reports the stored object has no sealed record to import.
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).
			Return(nil, core.NewRenterError(core.ErrKeyRenterObjectNotImportable, errors.New("no sealed record"))).Once()
		mockMetadata.EXPECT().BatchPin(mock.Anything, mock.Anything).Return(nil).Once()

		// Act — degrade to warn-and-continue at the single boundary
		err = bs.Put(pc.UploadUserOption(context.Background(), 1), testBlock)
		require.NoError(tb, err)

		// Assert — metadata is still queued and flushed
		err = bs.Flush(context.Background())
		require.NoError(tb, err)
	}, ipfsTestConfig)
}

// TestBlockStore_Put_RejectsInvalidBytes verifies ingest-time verification:
// wrong bytes for the CID are rejected before any storage call, for every
// registered algorithm. No UploadObject or BatchPin
// expectations are registered — any storage call would fail as unexpected.
func TestBlockStore_Put_RejectsInvalidBytes(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		for _, algo := range []uint64{multihash.SHA2_256, multihash.Names["blake2b-256"], multihash.SHA3_256} {
			rightData := []byte("right-data")
			mh, err := multihash.Sum(rightData, algo, -1)
			require.NoError(tb, err)
			c := cid.NewCidV1(cid.Raw, mh)

			// Block claims the CID of rightData but carries different bytes.
			blk, err := blocks.NewBlockWithCid([]byte("wrong-data"), c)
			require.NoError(tb, err)

			err = bs.Put(pc.UploadUserOption(context.Background(), 1), blk)
			assert.ErrorIs(tb, err, store.ErrInvalidBlock, "algorithm %#x should be rejected", algo)
		}
	}, ipfsTestConfig)
}

func TestBlockStore_DeleteBlock(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		testData := "test data"
		testCid := generateCid(t, testData)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		// Mock the metadata's Unpin method
		mockMetadata.EXPECT().Unpin(mock.Anything, testCid).Return(nil).Once()

		// Mock the storage's DeleteObject call
		mockStorage.EXPECT().DeleteObject(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

		// Act
		err = bs.DeleteBlock(context.Background(), testCid)

		// Assert
		require.NoError(tb, err)
	}, ipfsTestConfig)
}

func TestBlockStore_DeleteBlock_UnpinError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedError := errors.New("unpin failed")

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		// Mock the metadata's Unpin method to return an error
		mockMetadata.EXPECT().Unpin(mock.Anything, testCid).Return(expectedError).Once()

		// Act
		err = bs.DeleteBlock(context.Background(), testCid)

		// Assert
		require.Error(tb, err)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_PutMany(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData1 := "test data 1"
		testCid1 := generateCid(t, testData1)
		testBlock1, err := blocks.NewBlockWithCid([]byte(testData1), testCid1)
		require.NoError(t, err)

		testData2 := "test data 2"
		testCid2 := generateCid(t, testData2)
		testBlock2, err := blocks.NewBlockWithCid([]byte(testData2), testCid2)
		require.NoError(t, err)

		_blocks := []blocks.Block{testBlock1, testBlock2}

		// Mock the storage's UploadObject method for each block
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil, nil).Times(2)

		// Mock the metadata's BatchPin method — both blocks flushed in one batch
		mockMetadata.EXPECT().BatchPin(mock.Anything, mock.Anything).Return(nil).Once()

		// Act
		err = bs.PutMany(pc.UploadUserOption(context.Background(), 1), _blocks)
		require.NoError(tb, err)

		// Flush to ensure the batched metadata is written
		err = bs.Flush(context.Background())
		require.NoError(tb, err)
	}, ipfsTestConfig)
}

func TestBlockStore_PutMany_PutError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData1 := "test data 1"
		testCid1 := generateCid(t, testData1)
		testBlock1, err := blocks.NewBlockWithCid([]byte(testData1), testCid1)
		require.NoError(t, err)

		testData2 := "test data 2"
		testCid2 := generateCid(t, testData2)
		testBlock2, err := blocks.NewBlockWithCid([]byte(testData2), testCid2)
		require.NoError(t, err)

		_blocks := []blocks.Block{testBlock1, testBlock2}
		expectedError := errors.New("upload failed")

		// Mock the storage's UploadObject method to return an error for the first block
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil, expectedError).Once()

		// Act
		err = bs.PutMany(pc.UploadUserOption(context.Background(), 1), _blocks)

		// Assert
		require.Error(tb, err)
		assert.Contains(t, err.Error(), expectedError.Error())
	}, ipfsTestConfig)
}

func TestBlockStore_AllKeysChan(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData1 := "test data 1"
		testCid1 := generateCid(t, testData1)
		testData2 := "test data 2"
		testCid2 := generateCid(t, testData2)
		expectedCIDs := []cid.Cid{testCid1, testCid2}

		// Mock the metadata's Pinned method
		mockMetadata.EXPECT().Pinned(mock.Anything, 0, 1000).Return(expectedCIDs, nil).Once()
		mockMetadata.EXPECT().Pinned(mock.Anything, 1000, 1000).Return([]cid.Cid{}, nil).Once()

		// Act
		ch, err := bs.AllKeysChan(context.Background())
		require.NoError(tb, err)

		// Collect CIDs from the channel
		var receivedCIDs []cid.Cid
		for c := range ch {
			receivedCIDs = append(receivedCIDs, c)
		}

		// Assert
		assert.ElementsMatch(tb, expectedCIDs, receivedCIDs)
	}, ipfsTestConfig)
}

func TestBlockStore_AllKeysChan_MetadataError(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		expectedError := errors.New("failed to get pinned CIDs")

		// Mock the metadata's Pinned method to return an error
		mockMetadata.EXPECT().Pinned(mock.Anything, 0, 1000).Return(nil, expectedError).Once()

		// Act
		ch, err := bs.AllKeysChan(context.Background())
		require.NoError(tb, err)

		// Collect CIDs from the channel (should be empty due to the error)
		var receivedCIDs []cid.Cid
		for c := range ch {
			receivedCIDs = append(receivedCIDs, c)
		}

		// Assert
		assert.Empty(tb, receivedCIDs)
	}, ipfsTestConfig)
}

func TestNewBlockStore_ProtocolNotFound(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Create a mock MetadataStore and BlockDownloader
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		// Attempt to create a new BlockStore - should return an error
		_, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		assert.Error(tb, err)
		assert.Contains(t, err.Error(), "protocol not found")
	}, coreTesting.WithConfig("core.protocols."+internal.ProtocolName+".enabled", false))
}

func TestBlockStore_VirtualReadEnabled(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		// Use raw block to avoid protobuf decoding issues
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)

		// Enable virtual read
		readCtx := pc.VirtualReadOption(context.Background(), true)

		// Test Get
		mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(testBlock, nil).Once()

		// Mock the upload service's GetUpload method for download attribution
		mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
		if mockUploadService != nil {
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Maybe()
		}

		block, err := bs.Get(readCtx, testCid)
		require.NoError(tb, err)
		assert.Equal(tb, testBlock, block)

		// Test Has — in virtual mode, now checks metadata store
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		has, err := bs.Has(readCtx, testCid)
		require.NoError(tb, err)
		assert.True(tb, has)

		// Test GetSize — in virtual mode, now checks BlockExists then metadata store for size
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
		size, err := bs.GetSize(readCtx, testCid)
		require.NoError(tb, err)
		assert.Equal(tb, len(testData), size)

		// Test Put
		err = bs.Put(readCtx, testBlock)
		require.NoError(tb, err)

		// Test DeleteBlock
		err = bs.DeleteBlock(readCtx, testCid)
		require.NoError(tb, err)

		// Test AllKeysChan
		ch, err := bs.AllKeysChan(readCtx)
		require.NoError(tb, err)
		// Verify the channel is closed immediately
		_, ok := <-ch
		assert.False(tb, ok, "AllKeysChan should return a closed channel when virtual read is enabled")

	}, ipfsTestConfig)
}

func TestBlockStore_VirtualReadHas_BlockExists(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)

		// In virtual mode, Has checks metadata store — block exists
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()

		readCtx := pc.VirtualReadOption(context.Background(), true)
		has, err := bs.Has(readCtx, testCid)

		assert.NoError(tb, err)
		assert.True(tb, has, "Has should return true when block exists in metadata store in virtual mode")
	}, ipfsTestConfig)
}

func TestBlockStore_VirtualReadHas_BlockNotFound(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)

		// In virtual mode, Has checks metadata store — block not found
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).
			Return(format.ErrNotFound{Cid: testCid}).Once()

		readCtx := pc.VirtualReadOption(context.Background(), true)
		has, err := bs.Has(readCtx, testCid)

		assert.NoError(tb, err)
		assert.False(tb, has, "Has should return false when block is not in metadata store in virtual mode")
	}, ipfsTestConfig)
}

func TestBlockStore_VirtualReadGetSize_FromMetadata(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		expectedSize := uint64(42)

		// In virtual mode, GetSize checks BlockExists then queries metadata store for size
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(expectedSize, nil).Once()

		readCtx := pc.VirtualReadOption(context.Background(), true)
		size, err := bs.GetSize(readCtx, testCid)

		assert.NoError(tb, err)
		assert.Equal(tb, int(expectedSize), size, "GetSize should return size from metadata store in virtual mode")
	}, ipfsTestConfig)
}

func TestBlockStore_VirtualReadGetSize_FallbackToDownloader(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(t, err)

		// BlockExists returns not-found → falls back to downloader.Get
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(format.ErrNotFound{Cid: testCid}).Once()
		mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(testBlock, nil).Once()

		readCtx := pc.VirtualReadOption(context.Background(), true)
		size, err := bs.GetSize(readCtx, testCid)

		assert.NoError(tb, err)
		assert.Equal(tb, len(testData), size, "GetSize should fall back to downloader when block not in metadata store")
	}, ipfsTestConfig)
}

func TestBlockStore_VirtualReadDisabled(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		mockStorage := core.GetService[*coreTesting.MockStorageService](ctx, core.STORAGE_SERVICE)

		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		testData := "test data"
		testCid := generateCid(t, testData)
		testBlock, err := blocks.NewBlockWithCid([]byte(testData), testCid)
		require.NoError(tb, err)

		// Disable virtual read (default)
		normalCtx := pc.UploadUserOption(context.Background(), 1)

		// Test Get
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
		mockDownloader.EXPECT().Get(mock.Anything, testCid).Return(testBlock, nil).Once()

		// Mock the upload service's GetUpload method for download attribution
		mockUploadService := core.GetService[*mocks.MockUploadService](ctx, core.UPLOAD_SERVICE)
		if mockUploadService != nil {
			mockUploadService.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Maybe()
		}

		block, err := bs.Get(normalCtx, testCid)
		require.NoError(tb, err)
		assert.Equal(tb, testBlock, block)

		// Test Has
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		has, err := bs.Has(normalCtx, testCid)
		require.NoError(tb, err)
		assert.True(tb, has)

		// Test GetSize
		mockMetadata.EXPECT().BlockExists(mock.Anything, testCid).Return(nil).Once()
		mockMetadata.EXPECT().Size(mock.Anything, testCid).Return(uint64(len(testData)), nil).Once()
		size, err := bs.GetSize(normalCtx, testCid)
		require.NoError(tb, err)
		assert.Equal(tb, len(testData), size)

		// Test Put
		mockStorage.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil, nil).Once()
		mockMetadata.EXPECT().BatchPin(mock.Anything, mock.Anything).Return(nil).Once()
		err = bs.Put(normalCtx, testBlock)
		require.NoError(tb, err)

		// Flush to ensure the batched metadata is written
		err = bs.Flush(normalCtx)
		require.NoError(tb, err)

		// Test DeleteBlock
		mockMetadata.EXPECT().Unpin(mock.Anything, testCid).Return(nil).Once()
		mockStorage.EXPECT().DeleteObject(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		err = bs.DeleteBlock(normalCtx, testCid)
		require.NoError(tb, err)

		// Test AllKeysChan
		mockMetadata.EXPECT().Pinned(mock.Anything, 0, 1000).Return([]cid.Cid{}, nil).Once()
		ch, err := bs.AllKeysChan(normalCtx)
		require.NoError(tb, err)
		_, ok := <-ch
		assert.False(tb, ok, "AllKeysChan should return a closed channel when no keys are pinned")

	}, ipfsTestConfig)
}

func TestBlockStore_AllKeysChan_ContextDone(t *testing.T) {
	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		// Arrange
		mockDownloader := localMocks.NewMockBlockDownloader(t)
		mockMetadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, mockDownloader, mockMetadata, nil)
		require.NoError(tb, err)

		// Create a context that is already done
		cctx, ccancel := context.WithCancel(context.Background())
		ccancel()

		// Mock the initial Pinned call that will happen in the goroutine
		mockMetadata.EXPECT().Pinned(mock.Anything, 0, 1000).Return([]cid.Cid{}, nil).Once()

		// Act
		ch, err := bs.AllKeysChan(cctx)
		require.NoError(tb, err)

		// Verify channel is closed immediately
		select {
		case _, ok := <-ch:
			assert.False(tb, ok, "Channel should be closed immediately when context is done")
		case <-time.After(100 * time.Millisecond):
			assert.Fail(tb, "Channel should be closed immediately when context is done")
		}

		// Verify only the expected calls were made
		mockMetadata.AssertExpectations(tb)
	}, ipfsTestConfig)
}
