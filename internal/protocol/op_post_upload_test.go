package protocol

import (
	"context"
	"errors"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"go.lumeweb.com/portal-plugin-ipfs/internal/db"
	"go.lumeweb.com/portal-plugin-ipfs/internal/testing/mocks"
	"go.lumeweb.com/portal/core"
	"go.uber.org/zap"
)

// TestRootVerified covers the root gate decision: the root is verified when it
// is present in the workflow's done set or canonically ready in the block
// store; otherwise promotion to pinned is withheld.
func TestRootVerified(t *testing.T) {
	rootCid := testBlock(1).Cid()
	otherCid := testBlock(2).Cid()

	// Root present in the verified done set.
	assert.True(t, rootVerified(context.Background(), nil, rootCid, []cid.Cid{otherCid, rootCid}))

	// Root absent from the done set and no metadata store: not verified.
	assert.False(t, rootVerified(context.Background(), nil, rootCid, []cid.Cid{otherCid}))
}

// TestRootVerified_CanonicalReady covers the dedup path: a root stored by an
// earlier workflow has a metadata row and is canonically ready.
func TestRootVerified_CanonicalReady(t *testing.T) {
	rootCid := testBlock(1).Cid()

	mockStore := mocks.NewMockMetadataStore(t)
	mockStore.EXPECT().BlockExists(mock.Anything, rootCid).Return(nil).Once()
	assert.True(t, rootVerified(context.Background(), mockStore, rootCid, nil))

	mockMissing := mocks.NewMockMetadataStore(t)
	mockMissing.EXPECT().BlockExists(mock.Anything, rootCid).Return(errors.New("not found")).Once()
	assert.False(t, rootVerified(context.Background(), mockMissing, rootCid, nil))
}

// TestFailRootPin_MarksFailed verifies the gate's failure action: the pin is
// marked failed through the pin service.
func TestFailRootPin_MarksFailed(t *testing.T) {
	mockSvc := mocks.NewMockIPFSPinService(t)
	pin := &db.IPFSPin{}

	mockSvc.EXPECT().UpdatePinStatus(mock.Anything, mock.Anything, db.PinningStatusFailed, mock.Anything).Return(nil).Once()

	logger := &core.Logger{Logger: zap.NewNop()}
	failRootPin(context.Background(), mockSvc, pin, logger)
	mockSvc.AssertExpectations(t)
}

// TestFailRootPin_NilSafe verifies failRootPin does not panic when the pin
// service or pin is missing (best-effort failure reporting).
func TestFailRootPin_NilSafe(t *testing.T) {
	failRootPin(context.Background(), nil, nil, nil)
}
