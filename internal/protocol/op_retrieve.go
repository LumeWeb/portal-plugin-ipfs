package protocol

import (
	"context"
	"fmt"
	"strings"

	"github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
	"github.com/samber/lo"
	pluginCore "go.lumeweb.com/portal-plugin-ipfs/core"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pluginConfig "go.lumeweb.com/portal-plugin-ipfs/internal/config"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/dag"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/encoding"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	"go.lumeweb.com/portal-plugin-ipfs/internal/quota"
	quotaCore "go.lumeweb.com/portal-plugin-quota/core"
	"go.lumeweb.com/portal/core"
	"go.lumeweb.com/portal/db/models"
	"go.uber.org/zap"
)

// RetrieveOperationHandler handles fetching content from the IPFS network
type RetrieveOperationHandler struct {
	core.OperationHelper
}

func (h *RetrieveOperationHandler) ValidateRequest(_ context.Context, req *models.Request) error {
	if len(req.Hash) == 0 {
		return fmt.Errorf("hash is required")
	}
	return nil
}

func (h *RetrieveOperationHandler) Execute(ctx context.Context, req *models.Request) error {
	ctx, span := core.TraceMethod(ctx, "RetrieveOperationHandler.Execute")
	defer span.End()

	// Initialize progress tracker with manual mode for simple milestones
	tracker, err := InitializeManualProgressTracker(h, req.ID, core.OpTypeRetrieve, 10)
	if err != nil {
		return err
	}

	var workflowData PinWorkflowData
	err = h.StructuredWorkflowData(req.ID, &workflowData)
	if err != nil {
		return err
	}

	c, err := internal.CIDFromHash(req.Hash, req.CIDType)
	if err != nil {
		return fmt.Errorf("failed to create CID: %w", err)
	}

	protoCfg := h.Context().Config().GetProtocol(internal.ProtocolName).(*pluginConfig.ProtocolConfig)
	proto := h.Protocol().(ProtoNode)
	metadataStore := proto.GetMetadataStore()

	// Store quota check results for reservation management
	checkResults := &quota.QuotaCheckResults{}
	reservations := make(map[cid.Cid]*quota.BlockReservations)

	dagResult, localErr := resolveLocalDAG(h.Context(), metadataStore, c)
	if localErr != nil {
		h.Logger().Warn("Local DAG resolution failed; walking the network instead", zap.Error(localErr))
	}

	if dagResult == nil {
		dagResult, err = collectDAGCids(h.Context(), proto, c, true, lo.FromPtrOr(req.UserID, 0))
		if err != nil {
			return fmt.Errorf("failed to collect DAG CIDs virtually: %w", err)
		}
	}

	h.setProgressOrWarn(tracker, 30)

	// Filter out the root CID to get only child CIDs
	childCids := lo.Filter(dagResult.Cids, func(item cid.Cid, _ int) bool {
		return !item.Equals(c)
	})

	// Check download quota for the root block size
	if req.UserID != nil && *req.UserID > 0 {
		checkResult, err := quota.CheckWithReservation(ctx, h.Context(), quota.CheckTypeDownload, *req.UserID, dagResult.CIDSizes[c], quota.CheckDownloadQuota)
		if err != nil {
			return err
		}
		checkResults.Download = checkResult
	}

	if len(childCids) > 0 {
		// Validate user ID before processing
		if err := h.validateUserID(req.UserID, checkResults.Download); err != nil {
			return err
		}

		// Calculate total child size using DAG result (faster than loop)
		childTotalSize := dagResult.TotalSize - dagResult.CIDSizes[c]

		// Quick non-reservation quota check for the cumulative size
		// This provides an early failure if the user doesn't have enough quota
		if childTotalSize > 0 {
			err = quota.ValidateUploadQuota(ctx, h.Context(), *req.UserID, childTotalSize)
			if err != nil {
				cleanupDownloadReservation(checkResults.Download)
				return err
			}
		}

		// Create per-block reservations for upload and storage quota using cached sizes
		// This ensures each block has its own reservation for accurate tracking
		childCidSet := lo.SliceToMap(childCids, func(c cid.Cid) (cid.Cid, struct{}) {
			return c, struct{}{}
		})
		childSizes := lo.PickBy(dagResult.CIDSizes, func(c cid.Cid, size uint64) bool {
			return size > 0 && lo.HasKey(childCidSet, c)
		})

		reservations, err = CreatePerBlockReservationsWithSizes(ctx, h.Context(), *req.UserID, childSizes)
		if err != nil {
			cleanupDownloadReservation(checkResults.Download)
			return err
		}
	}

	h.setProgressOrWarn(tracker, 50)

	// ==== ACTUAL COLLECTION PHASE (ONLY IF RESERVATIONS PASS) ====
	// Actual storage attributes every fetched block to a user's shared space,
	// so an uploading user identity is required before any block is stored.
	userID := lo.FromPtrOr(req.UserID, 0)
	if userID == 0 {
		return fmt.Errorf("user ID is required")
	}

	if len(childCids) > 0 {
		// Collect and store the actual blocks now that reservations are secured
		// This performs the real fetch and storage to blockstore
		// The DAG service automatically stores blocks when not in virtual mode
		dagResult, err = collectDAGCids(h.Context(), proto, c, false, userID)
		if err != nil {
			h.Logger().Error("Failed to collect and store DAG CIDs", zap.Error(err))
			cleanupDownloadReservation(checkResults.Download)
			return fmt.Errorf("failed to collect and store DAG CIDs: %w", err)
		}

		// Flush buffered metadata to the database before any DB lookups.
		// collectDAGCids stores blocks via BlockStore.Put -> batcher.Add,
		// but the batcher only auto-flushes at batch-size boundaries.
		// Without an explicit flush, subsequent quota lookups will fail
		// with "record not found".
		if flusher := proto.GetBlockstoreFlusher(); flusher != nil {
			if err := flusher.Flush(ctx); err != nil {
				h.Logger().Error("Failed to flush block metadata", zap.Error(err))
			}
		}

		h.setProgressOrWarn(tracker, 70)

		// Include both parent and child CIDs in the workflow data
		allCids := append([]cid.Cid{c}, childCids...)
		workflowData.Cids = lo.Map(allCids, func(item cid.Cid, index int) string {
			return item.String()
		})

		err = h.UpdateWorkflowDataStruct(req.ID, &workflowData)
		if err != nil {
			h.Logger().Error("Failed to update workflow data", zap.Error(err))
			quota.ReleaseBlockReservationsMap(reservations)
			cleanupDownloadReservation(checkResults.Download)
			return err
		}

		h.setProgressOrWarn(tracker, 90)
	} else {
		// Single-block DAG (root block only, no children). There are no child
		// CIDs to collect, but the root block must still be fetched and stored
		// so a Ready IPFSBlock row exists for the store/confirm operations.
		// Without it, StoreOperationHandler.MarkBlockReady finds no row and
		// ConfirmOperationHandler.BlockExists fails with "block not ready",
		// leaving the workflow stuck in a retry loop.
		dagResult, err = collectDAGCids(h.Context(), proto, c, false, userID)
		if err != nil {
			h.Logger().Error("Failed to collect and store DAG CIDs", zap.Error(err))
			cleanupDownloadReservation(checkResults.Download)
			return fmt.Errorf("failed to collect and store DAG CIDs: %w", err)
		}

		// Flush buffered metadata to the database before any DB lookups.
		// collectDAGCids stores blocks via BlockStore.Put -> batcher.Add,
		// but the batcher only auto-flushes at batch-size boundaries. If the
		// flush fails, no Ready IPFSBlock row is committed, so ConfirmOperation
		// would fail with "block not ready" and retry forever. Surface the
		// error (and release the download reservation) instead of proceeding.
		if flusher := proto.GetBlockstoreFlusher(); flusher != nil {
			if err := flusher.Flush(ctx); err != nil {
				h.Logger().Error("Failed to flush block metadata", zap.Error(err))
				cleanupDownloadReservation(checkResults.Download)
				return fmt.Errorf("failed to flush block metadata: %w", err)
			}
		}

		// Best-effort space convergence for the single root block; logged only.
		if convErr := ConvergePinnedBlocks(h.Context(), proto, *req.UserID, []cid.Cid{c}); convErr != nil {
			h.Logger().Warn("Space convergence failed", zap.Error(convErr))
		}

		// Persist the root CID so the store/confirm operations can process it.
		workflowData.Cids = []string{c.String()}
		err = h.UpdateWorkflowDataStruct(req.ID, &workflowData)
		if err != nil {
			h.Logger().Error("Failed to update workflow data", zap.Error(err))
			cleanupDownloadReservation(checkResults.Download)
			return err
		}
	}

	// ==== UPLOAD PROCESSING ====
	if len(childCids) > 0 && reservations != nil {
		uploadSvc := core.GetService[pluginCore.UploadService](h.Context(), pluginCore.UPLOAD_SERVICE)
		if uploadSvc == nil {
			h.Logger().Error("Upload service not available")
			quota.ReleaseBlockReservationsMap(reservations)
			cleanupDownloadReservation(checkResults.Download)
			return fmt.Errorf("upload service not available")
		}

		// Set client IP in context for quota tracking
		ctx = pc.ClientIPOption(ctx, req.SourceIP)

		// Fetch and prepare all child blocks metadata before processing.
		// Blocks missing from local storage are fetched and stored here, so every
		// write carries the pinning user's identity.
		var validChildCids []cid.Cid
		getCtx, cancel := context.WithTimeout(ctx, protoCfg.BlockStore.Timeout)

		// Skip quota check for internal retrieve operations
		getCtx = pc.SkipQuotaCheckOption(getCtx, true)

		// Carry the pinning user's identity so fetched blocks are stored into that
		// user's shared space when the DAG service writes them back.
		getCtx = pc.UploadUserOption(getCtx, *req.UserID)

		for _, childCid := range childCids {
			if _, ok := reservations[childCid]; !ok {
				// Skip CIDs without reservations
				continue
			}

			if h.fetchAndPrepareChildBlock(getCtx, proto, metadataStore, childCid) {
				validChildCids = append(validChildCids, childCid)
			}
		}
		cancel()

		// fetchAndPrepareChildBlock stores freshly fetched blocks via BlockStore.Put,
		// whose metadata is buffered in the batcher. ProcessUpload reads sizes from
		// committed rows, so flush before any DB lookups (same rationale as the
		// post-collection flush above).
		if flusher := proto.GetBlockstoreFlusher(); flusher != nil {
			if err := flusher.Flush(ctx); err != nil {
				h.Logger().Error("Failed to flush fetched block metadata", zap.Error(err))
				quota.ReleaseBlockReservationsMap(reservations)
				cleanupDownloadReservation(checkResults.Download)
				return fmt.Errorf("failed to flush fetched block metadata: %w", err)
			}
		}

		err = uploadSvc.ProcessUpload(ctx, validChildCids, *req.UserID, reservations)
		if err != nil {
			h.Logger().Error("Failed to batch process child blocks", zap.Error(err))
			quota.ReleaseBlockReservationsMap(reservations)
			cleanupDownloadReservation(checkResults.Download)
			return err
		}

		// Best-effort space convergence: register the pinned DAG blocks in
		// the pinning user's shared space. Failures are logged only and never
		// fail the pin itself.
		if convErr := ConvergePinnedBlocks(h.Context(), proto, *req.UserID, append([]cid.Cid{c}, childCids...)); convErr != nil {
			h.Logger().Warn("Space convergence failed", zap.Error(convErr))
		}
	}

	h.setProgressOrWarn(tracker, 100)

	return nil
}

func (h *RetrieveOperationHandler) GetStatus(_ context.Context, req *models.Request) (*core.RequestStatus, error) {
	return h.GetStatusFromWorkflowData(req.ID, req)
}

func (h *RetrieveOperationHandler) Cleanup(_ context.Context, _ *models.Request) error {
	// No cleanup needed for retrieve operation
	return nil
}

func NewRetrieveOperation(ctx core.Context) core.Operation {
	return core.NewRetrieveOperation(internal.ProtocolName, &RetrieveOperationHandler{
		OperationHelper: core.NewProtocolOperationHelper(ctx, internal.ProtocolName),
	})
}

// setProgressOrWarn is a helper to set progress and log warnings
func (h *RetrieveOperationHandler) setProgressOrWarn(tracker *core.ProgressTracker, progress float64) {
	if err := tracker.SetProgress(progress); err != nil {
		h.Logger().Warn("Failed to update progress", zap.Error(err))
	}
}

// cleanupDownloadReservation releases download reservation if it exists
func cleanupDownloadReservation(downloadReservation *quotaCore.QuotaCheckResult) {
	if downloadReservation != nil {
		downloadReservation.ReleaseReservation()
	}
}

// cleanupReservations releases the download reservation
func cleanupReservations(downloadReservation *quotaCore.QuotaCheckResult) {
	cleanupDownloadReservation(downloadReservation)
}

// fetchAndPrepareChildBlock fetches a child block and updates UnixFS metadata
// Returns true if successful, false if the block should be skipped
func (h *RetrieveOperationHandler) fetchAndPrepareChildBlock(
	ctx context.Context,
	proto ProtoNode,
	metadataStore pluginCore.MetadataStore,
	childCid cid.Cid,
) bool {
	block, err := proto.GetNode().GetBlock(ctx, childCid)
	if err != nil {
		h.Logger().Error("Failed to fetch child block", zap.Stringer("cid", childCid), zap.Error(err))
		return false
	}

	// Update UnixFS metadata
	if metadataStore != nil {
		pinnedBlock := pluginCore.PinnedBlock{
			Cid:  childCid,
			Node: block,
			Size: uint64(len(block.RawData())),
		}
		unixFSNode, err := store.ExtractNodeMetadata(h.Logger(), pinnedBlock)
		if err == nil {
			if err := metadataStore.UpdateUnixFSMetadata(childCid, unixFSNode); err != nil {
				h.Logger().Warn("Failed to update UnixFS metadata", zap.Stringer("cid", childCid), zap.Error(err))
			}
		}
	}

	return true
}

// validateUserID validates that a user ID is provided and releases download reservation on failure
func (h *RetrieveOperationHandler) validateUserID(userID *uint, downloadReservation *quotaCore.QuotaCheckResult) error {
	if userID == nil || *userID == 0 {
		cleanupDownloadReservation(downloadReservation)
		return fmt.Errorf("user ID is required")
	}
	return nil
}

func isRecoverableNodeError(err error) bool {
	return !strings.Contains(err.Error(), "protobuf:")
}

// DAGCollectResult holds the results of a DAG collection operation
type DAGCollectResult struct {
	Cids      []cid.Cid          // All CIDs in the DAG (normalized)
	TotalSize uint64             // Total size of all blocks in bytes
	CIDSizes  map[cid.Cid]uint64 // Size of each individual block
}

// collectDAGCids walks the DAG to collect all CIDs and their sizes
// If virtualOnly is true, performs a virtual read (no quota checking, no storage)
// If virtualOnly is false, fetches and stores blocks automatically via DAG service.
// userID attributes stored blocks to a user's shared space; it is only used in
// the actual collection phase (virtual reads store nothing).
func collectDAGCids(
	ctx core.Context,
	ipfs ProtoNode,
	c cid.Cid,
	virtualOnly bool,
	userID uint,
) (*DAGCollectResult, error) {
	// Set virtual mode based on parameter
	var getCtx context.Context
	getCtx = ctx
	if virtualOnly {
		getCtx = pc.VirtualReadOption(ctx, true)
	}

	// Carry the pinning user's identity so fetched blocks are stored into that
	// user's shared space when the DAG service writes them back.
	if userID > 0 {
		getCtx = pc.UploadUserOption(getCtx, userID)
	}

	// Skip quota check for internal retrieve operations
	getCtx = pc.SkipQuotaCheckOption(getCtx, true)
	var cancel context.CancelFunc
	getCtx, cancel = context.WithTimeout(getCtx, ctx.Config().GetProtocol(internal.ProtocolName).(*pluginConfig.ProtocolConfig).BlockStore.Timeout)

	var cids []cid.Cid
	cidSizes := make(map[cid.Cid]uint64)
	var totalSize uint64

	opts := &dag.WalkDAGOptions{
		NormalizeCID: true,
		Concurrent:   true,
		IgnoreErrors: true,
		Logger:       ipfs.Logger(),
	}

	err := dag.WalkDAG(getCtx, ipfs.GetNode().DagService(), c, func(_ context.Context, cid cid.Cid, node *merkledag.ProtoNode) error {
		// Get block size from the node
		blockSize := uint64(len(node.RawData()))
		cidSizes[cid] = blockSize
		totalSize += blockSize

		cids = append(cids, cid)

		return nil
	}, opts)

	cancel()

	return &DAGCollectResult{
		Cids:      cids,
		TotalSize: totalSize,
		CIDSizes:  cidSizes,
	}, err
}

// resolveLocalDAG returns the DAG rooted at root from local metadata only, or a
// nil result when portal does not hold that graph so the caller walks the
// network. Sizes are those recorded when each block was stored.
func resolveLocalDAG(ctx context.Context, metadataStore pluginCore.MetadataStore, root cid.Cid) (*DAGCollectResult, error) {
	if metadataStore == nil {
		return nil, nil
	}

	// Stored CIDs are always V1, so an unnormalized lookup could miss a graph
	// portal already holds.
	root = encoding.NormalizeCid(root)

	// ResolveDAG hides blocks registered without data and Unpin removes link rows
	// while a parent stays ready, so either gap means the local graph is partial.
	incomplete, err := metadataStore.LocalGraphIncomplete(ctx, root)
	if err != nil {
		return nil, fmt.Errorf("failed to check local DAG completeness: %w", err)
	}
	if incomplete {
		return nil, nil
	}

	nodes, err := metadataStore.ResolveDAG(ctx, root)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve DAG locally: %w", err)
	}

	holdsRoot := false
	cids := make([]cid.Cid, 0, len(nodes))
	cidSizes := make(map[cid.Cid]uint64, len(nodes))
	var totalSize uint64

	for _, node := range nodes {
		if node.CID.Equals(root) {
			holdsRoot = true
		}
		cids = append(cids, node.CID)
		cidSizes[node.CID] = node.Size
		totalSize += node.Size
	}

	if !holdsRoot {
		return nil, nil
	}

	return &DAGCollectResult{
		Cids:      cids,
		TotalSize: totalSize,
		CIDSizes:  cidSizes,
	}, nil
}
