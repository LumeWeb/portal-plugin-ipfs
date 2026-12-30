package tests

import (
	"context"
	"errors"
	"testing"

	blocks "github.com/ipfs/go-block-format"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	pluginCore "go.lumeweb.com/portal-plugin-ipfs/core"
	internal "go.lumeweb.com/portal-plugin-ipfs/internal"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	protomock "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/mock_tests"
	store "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	localMocks "go.lumeweb.com/portal-plugin-ipfs/internal/testing/mocks"
	"go.lumeweb.com/portal/core"
	coreTesting "go.lumeweb.com/portal/core/testing"
	"go.lumeweb.com/portal/core/testing/mocks"
	coremodels "go.lumeweb.com/portal/db/models"
	"go.lumeweb.com/portal/service"
)

const (
	spaceDedupUserAlpha uint = 11
	spaceDedupUserBeta  uint = 22
)

// spaceImportCall records one ImportObjectToSpace call that flowed through the
// real StorageService facade.
type spaceImportCall struct {
	userID    uint
	protocol  string
	objectKey []byte
}

// recordingRenter wraps the stateful renter mock to record the space-aware calls
// it cannot expose: the shared mock keys objects protocol-wide, so per-user
// attribution and dedup imports are invisible without this wrapper.
type recordingRenter struct {
	*coreTesting.MockRenterService

	imports    []spaceImportCall
	multipart  int
	lastUpload *core.MultipartUploadParams
}

func newRecordingRenter(tb coreTesting.TB) *recordingRenter {
	return &recordingRenter{MockRenterService: coreTesting.NewMockRenterService(tb)}
}

// ImportObjectToSpace records the space-membership import instead of failing
// like the default "not implemented" mock.
func (r *recordingRenter) ImportObjectToSpace(_ context.Context, userID uint, protocol string, objectKey []byte) error {
	r.imports = append(r.imports, spaceImportCall{userID: userID, protocol: protocol, objectKey: objectKey})
	return nil
}

func (r *recordingRenter) UploadObjectMultipart(ctx context.Context, params *core.MultipartUploadParams) error {
	r.multipart++
	r.lastUpload = params
	return r.MockRenterService.UploadObjectMultipart(ctx, params)
}

// TestBlockStore_E2E_SpacePlacementAndDedupImport drives plugin BlockStore.Put
// through the real StorageService facade with a recording renter: fresh uploads
// land in the uploading user's space, a duplicate CID imports the first artifact
// for the new user with zero re-uploads. The workflow E2E suite covers the CAR
// equivalent, but its shared stateful mock cannot expose per-user attribution,
// so this test pins it at the plugin↔facade boundary instead.
func TestBlockStore_E2E_SpacePlacementAndDedupImport(t *testing.T) {
	var (
		renter     *recordingRenter
		uploadMock *mocks.MockUploadService
		// knownUploads simulates production upload records: a CID seen once has
		// an upload record by the time a duplicate arrives (ProcessUpload wrote
		// it), so the facade's GetUpload hits and routes to a space import.
		knownUploads = map[string]bool{}
	)

	renterOpt := coreTesting.WithMockService(core.RENTER_SERVICE, func(tb coreTesting.TB, _ coreTesting.TestContext) any {
		renter = newRecordingRenter(tb)
		return renter
	})

	uploadOpt := coreTesting.WithMockService(core.UPLOAD_SERVICE, func(tb coreTesting.TB, _ coreTesting.TestContext) any {
		uploadMock = mocks.NewMockUploadService(tb)
		uploadMock.EXPECT().GetUpload(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, _ string, objectHash core.StorageHash) (*coremodels.Upload, error) {
				key := objectHash.String()
				if knownUploads[key] {
					return &coremodels.Upload{Protocol: internal.ProtocolName}, nil // cache hit
				}
				knownUploads[key] = true                   // first sighting: record gets created downstream
				return nil, errors.New("upload not found") // cache miss
			}).Maybe()
		return uploadMock
	})

	// Real facade over the recording renter (dependency order: renter + upload
	// are registered before storage init grabs them).
	storageOpt := coreTesting.WithServiceFactory(core.STORAGE_SERVICE, service.NewStorageService)

	opts := coreTesting.CombineOptions(ipfsTestConfig, renterOpt, uploadOpt, storageOpt)

	coreTesting.RunTestCase(t, func(tb coreTesting.TB, ctx coreTesting.TestContext) {
		require.NotNil(tb, renter, "recording renter must be registered before the test body runs")
		require.NotNil(tb, uploadMock, "upload service mock must be registered before the test body runs")

		// The facade resolves file/object keys through the protocol; GetProtocolMock
		// leaves EncodeFileName unstubbed, so add the real encoding behavior here.
		protoMock, ok := core.GetProtocol(internal.ProtocolName).(*protomock.MockProtoNode)
		require.True(tb, ok, "protocol registry must expose the mock proto node")
		protoMock.EXPECT().EncodeFileName(mock.Anything).RunAndReturn(func(h core.StorageHash) string {
			return h.Multihash().B58String()
		}).Maybe()

		downloader := localMocks.NewMockBlockDownloader(t)
		metadata := localMocks.NewMockMetadataStore(t)
		bs, err := store.NewBlockStore(ctx, downloader, metadata, nil)
		require.NoError(tb, err)

		data := []byte("space placement + dedup import e2e block")
		testCid := generateCid(t, string(data))
		block, err := blocks.NewBlockWithCid(data, testCid)
		require.NoError(tb, err)
		expectedName := internal.NewIPFSHash(testCid).Multihash().B58String()

		storage := core.GetService[core.StorageService](ctx, core.STORAGE_SERVICE)
		require.NotNil(tb, storage, "real storage facade must be wired")

		var pinned []pluginCore.PinnedBlock
		metadata.EXPECT().BatchPin(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, batch []pluginCore.PinnedBlock) error {
				pinned = append(pinned, batch...)
				return nil
			}).Maybe()

		// --- Put 1: fresh block under user alpha → facade MISS → multipart upload
		//     attributed to alpha (space placement).
		alphaCtx := pc.UploadUserOption(context.Background(), spaceDedupUserAlpha)
		require.NoError(tb, bs.Put(alphaCtx, block))

		require.Equal(tb, 1, renter.multipart, "fresh block must multipart-upload exactly once")
		require.NotNil(tb, renter.lastUpload)
		require.Equal(tb, spaceDedupUserAlpha, renter.lastUpload.UserID, "multipart upload must carry the uploading user's identity")
		require.Equal(tb, internal.ProtocolName, renter.lastUpload.Bucket)
		require.Equal(tb, expectedName, renter.lastUpload.FileName)
		require.Equal(tb, uint64(len(data)), renter.lastUpload.Size)
		require.Empty(tb, renter.imports, "a fresh block must not trigger a space import")

		// --- Put 2: SAME CID under user beta → facade HIT (upload record exists)
		//     → single ImportObjectToSpace(beta), zero re-upload.
		betaCtx := pc.UploadUserOption(context.Background(), spaceDedupUserBeta)
		require.NoError(tb, bs.Put(betaCtx, block))

		require.Len(tb, renter.imports, 1, "existing CID must import into exactly one space")
		imp := renter.imports[0]
		require.Equal(tb, spaceDedupUserBeta, imp.userID, "import must target the NEW user's space")
		require.Equal(tb, internal.ProtocolName, imp.protocol)
		require.Equal(tb, []byte(expectedName), imp.objectKey, "import object key must be the protocol-encoded CID")
		require.Equal(tb, 1, renter.multipart, "dedup import must not re-upload the artifact")

		// --- Put 3: DIFFERENT fresh block under alpha → still a normal upload.
		data2 := []byte("second distinct block for per-CID routing")
		cid2 := generateCid(t, string(data2))
		block2, err := blocks.NewBlockWithCid(data2, cid2)
		require.NoError(tb, err)
		expectedName2 := internal.NewIPFSHash(cid2).Multihash().B58String()

		require.NoError(tb, bs.Put(alphaCtx, block2))
		require.Equal(tb, 2, renter.multipart, "a distinct fresh block must upload normally")
		require.Len(tb, renter.imports, 1, "only the duplicate CID may import")
		require.NotNil(tb, renter.lastUpload)
		require.Equal(tb, expectedName2, renter.lastUpload.FileName, "second upload must store the second CID's artifact")

		// --- Metadata batcher flush records all three puts: the dedup pair (same
		//     CID twice) plus the distinct block — even a facade cache hit still
		//     reaches plugin metadata.
		require.NoError(tb, bs.Flush(context.Background()))
		require.Len(tb, pinned, 3)
		require.Equal(tb, testCid, pinned[0].Cid)
		require.Equal(tb, testCid, pinned[1].Cid)
		require.Equal(tb, cid2, pinned[2].Cid)
	}, opts)
}
