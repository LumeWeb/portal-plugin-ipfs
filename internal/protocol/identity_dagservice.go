package protocol

import (
	"context"

	format "github.com/ipfs/go-ipld-format"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
)

// identityDagService wraps a format.DAGService so every node write carries the
// uploading user's identity. boxo's UnixFS builder writes packaged nodes with
// context.TODO(), so identity cannot be threaded through the generator; injecting
// it at this boundary attributes every block written during packaging.
type identityDagService struct {
	format.DAGService
	userID uint
}

// newIdentityDagService wraps ds so Add calls carry userID in context.
func newIdentityDagService(ds format.DAGService, userID uint) format.DAGService {
	return &identityDagService{DAGService: ds, userID: userID}
}

// Add stores the node with the uploading user's identity injected into context.
func (s *identityDagService) Add(ctx context.Context, node format.Node) error {
	return s.DAGService.Add(pc.UploadUserOption(ctx, s.userID), node)
}
