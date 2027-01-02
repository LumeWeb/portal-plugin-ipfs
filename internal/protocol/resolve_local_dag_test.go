package protocol

import (
	"context"
	"errors"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"go.lumeweb.com/portal-plugin-ipfs/internal/testing/mocks"
	core "go.lumeweb.com/portal/core"
)

func decodeCID(t *testing.T, s string) cid.Cid {
	t.Helper()
	c, err := cid.Decode(s)
	require.NoError(t, err)
	return c
}

// TestResolveLocalDAG_HoldsRoot verifies that content portal already stores is
// described by local metadata, so a retrieve does not fetch every block just to
// learn the graph's shape and sizes.
func TestResolveLocalDAG_HoldsRoot(t *testing.T) {
	root := decodeCID(t, "QmXoypizjW3WknFiJnKLwHCnL72vedxjQkDDP1mXWo6uco")
	child := decodeCID(t, "QmNdr9DzL38nQyASPbvSuzkTeX7FSjojyW6EMbs81sC4iv")

	mockStore := mocks.NewMockMetadataStore(t)
	mockStore.EXPECT().ResolveDAG(mock.Anything, root).Return([]core.DAGBlockNode{
		{CID: root, Size: 100},
		{CID: child, Size: 50},
	}, nil).Once()

	result, err := resolveLocalDAG(context.Background(), mockStore, root)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, uint64(150), result.TotalSize)
	require.Equal(t, uint64(100), result.CIDSizes[root])
	require.Len(t, result.Cids, 2)
}

// TestResolveLocalDAG_RootNotHeld verifies that content portal does not store
// yields no result, leaving the caller to fall back to a network walk.
func TestResolveLocalDAG_RootNotHeld(t *testing.T) {
	root := decodeCID(t, "QmXoypizjW3WknFiJnKLwHCnL72vedxjQkDDP1mXWo6uco")
	other := decodeCID(t, "QmP68x398CKjjKSYHaqJr9iJdksM6TRTckhtcfw6HANt2F")

	mockStore := mocks.NewMockMetadataStore(t)
	mockStore.EXPECT().ResolveDAG(mock.Anything, root).Return([]core.DAGBlockNode{
		{CID: other, Size: 10},
	}, nil).Once()

	result, err := resolveLocalDAG(context.Background(), mockStore, root)
	require.NoError(t, err)
	require.Nil(t, result)
}

// TestResolveLocalDAG_StoreError verifies a failing metadata lookup is reported
// rather than silently downgraded to the network walk.
func TestResolveLocalDAG_StoreError(t *testing.T) {
	root := decodeCID(t, "QmXoypizjW3WknFiJnKLwHCnL72vedxjQkDDP1mXWo6uco")

	mockStore := mocks.NewMockMetadataStore(t)
	mockStore.EXPECT().ResolveDAG(mock.Anything, root).Return(nil, errors.New("db down")).Once()

	result, err := resolveLocalDAG(context.Background(), mockStore, root)
	require.Nil(t, result)
	require.ErrorContains(t, err, "db down")
}
