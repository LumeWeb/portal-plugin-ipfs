package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"

	"github.com/ipfs/boxo/blockservice"
	"github.com/ipfs/boxo/blockstore"
	"github.com/ipfs/boxo/datastore/dshelp"
	"github.com/ipfs/boxo/exchange/offline"
	"github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	ds "github.com/ipfs/go-datastore"
	levelds "github.com/ipfs/go-ds-leveldb"
	ipfsLog "github.com/ipfs/go-log/v2"
	contentArchive "go.lumeweb.com/ipfs-content/archive"
	contentUnixFS "go.lumeweb.com/ipfs-content/unixfs"
	pluginCore "go.lumeweb.com/portal-plugin-ipfs/core"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pluginConfig "go.lumeweb.com/portal-plugin-ipfs/internal/config"
	pluginDb "go.lumeweb.com/portal-plugin-ipfs/internal/db"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/ipfs"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store/downloader"
	pluginUpload "go.lumeweb.com/portal-plugin-ipfs/internal/upload"
	"go.lumeweb.com/portal/config"
	"go.lumeweb.com/portal/core"
	"go.lumeweb.com/portal/db/models/data_models"
	pevent "go.lumeweb.com/portal/event"
	"go.lumeweb.com/portal/service"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

var _ core.Protocol = (*Protocol)(nil)
var _ core.StorageProtocol = (*Protocol)(nil)
var _ core.ProtocolGetPinHandler = (*Protocol)(nil)
var _ core.ProtocolDAGProvider = (*Protocol)(nil)
var _ core.ProtocolExportAccessController = (*Protocol)(nil)
var _ core.ProtocolPinHandler = (*pinHandler)(nil)

// Helper functions for operation names
func confirmOperationName() string {
	return core.OperationName(internal.ProtocolName, "confirm")
}

type ProtoNode interface {
	core.Protocol
	core.StorageProtocol
	GetNode() ipfs.IPFSNode
	GetIPNSNode() pluginCore.IPNSNodeAccess
	GetMetadataStore() pluginCore.MetadataStore
	GetNodeFactory() *ipfs.NodeFactory
	GetBlockstoreFlusher() store.Flusher
	RestartNode() error
}

// Ensure Protocol implements IPNSBoxoServices
var _ pluginCore.IPNSBoxoServices = (*Protocol)(nil)

type Protocol struct {
	*core.BaseComponent
	node          ipfs.IPFSNode
	metadataStore *store.MetadataStoreDefault
	pin           core.PinService
	coordinator   core.WorkflowCoordinator
	nodeFactory   *ipfs.NodeFactory
	virtualBS     *store.VirtualBlockStore
	nodeMutex     sync.RWMutex
}

// GetIPNSNode returns the IPNS node access interface for IPNS operations
func (p *Protocol) GetIPNSNode() pluginCore.IPNSNodeAccess {
	return p.node
}

// GetBlockstoreFlusher returns the blockstore flusher for flushing buffered metadata.
func (p *Protocol) GetBlockstoreFlusher() store.Flusher {
	return p.virtualBS
}

type pinHandler struct {
}

func (p pinHandler) CreateProtocolPin(ctx context.Context, id uint, data any) error {
	ctx, span := core.TraceMethod(ctx, "pinHandler.CreateProtocolPin")
	defer span.End()

	return nil
}

func (p pinHandler) GetProtocolPin(ctx context.Context, tx *gorm.DB, id uint) (any, error) {
	ctx, span := core.TraceMethod(ctx, "pinHandler.GetProtocolPin")
	defer span.End()

	return nil, nil
}

func (p pinHandler) UpdateProtocolPin(ctx context.Context, id uint, data any) error {
	ctx, span := core.TraceMethod(ctx, "pinHandler.UpdateProtocolPin")
	defer span.End()

	return nil
}

func (p pinHandler) DeleteProtocolPin(ctx context.Context, id uint) error {
	ctx, span := core.TraceMethod(ctx, "pinHandler.DeleteProtocolPin")
	defer span.End()

	return nil
}

func (p pinHandler) QueryProtocolPin(ctx context.Context, query any) *gorm.DB {
	ctx, span := core.TraceMethod(ctx, "pinHandler.QueryProtocolPin")
	defer span.End()

	return nil
}

func (p pinHandler) GetProtocolPinModel() data_models.PinDataModel {
	return nil
}

func (p *Protocol) PinHandler() core.ProtocolPinHandler {
	return &pinHandler{}
}

func (p *Protocol) ID() string {
	return p.Name()
}

// NewProtocolWorkflows creates the list of workflows for the IPFS protocol
func NewProtocolWorkflows(p core.Protocol) []core.WorkflowDefinition {
	return []core.WorkflowDefinition{
		newPinWorkflow(),
		newUploadWorkflow(p.Name()),
		newTUSUploadWorkflow(p.Name()),
		newFilePathWorkflow(),
	}
}

func (p *Protocol) Workflows() []core.WorkflowDefinition {
	return NewProtocolWorkflows(p)
}

func pinWorkflowSteps() []core.OperationStep {
	return []core.OperationStep{
		newRetryStep(core.RetrieveOperationName(internal.ProtocolName)),
		newRetryStep(core.ScanOperationName(internal.ProtocolName)),
		newRetryStep(core.StoreOperationName(internal.ProtocolName)),
		newContinueStep(core.PublishOperationName(internal.ProtocolName)),
		newRetryStep(confirmOperationName()),
	}
}

func publishWorkflowSteps() []core.OperationStep {
	return []core.OperationStep{
		newRetryStep(core.PublishOperationName(internal.ProtocolName)),
	}
}

func newPinWorkflow() core.WorkflowDefinition {
	return core.WorkflowDefinition{
		Name:                 PIN_WORKFLOW,
		AutoTriggerFirstStep: true,
		Steps:                pinWorkflowSteps(),
	}
}

func newUploadWorkflow(protocolName string) core.WorkflowDefinition {
	return core.WorkflowDefinition{
		Name:                 UPLOAD_WORKFLOW,
		AutoTriggerFirstStep: true,
		Steps: []core.OperationStep{
			newRetryStep(core.PostUploadOperationName(protocolName)),
		},
	}
}

func newTUSUploadWorkflow(protocolName string) core.WorkflowDefinition {
	return core.WorkflowDefinition{
		Name:                 TUS_UPLOAD_WORKFLOW,
		AutoTriggerFirstStep: true,
		Steps: append([]core.OperationStep{
			newRetryStep(core.TUSUploadOperationName(protocolName)),
		}, publishWorkflowSteps()...),
	}
}

func newFilePathWorkflow() core.WorkflowDefinition {
	return core.WorkflowDefinition{
		Name:                 FILE_PATH_WORKFLOW,
		AutoTriggerFirstStep: true,
		Steps: []core.OperationStep{
			newRetryStep(FilePathOperationName()),
		},
	}
}

func newRetryStep(operation string) core.OperationStep {
	return core.OperationStep{
		Operation:       operation,
		FailureBehavior: core.RetryStep,
		ID:              operation,
	}
}

func newContinueStep(operation string) core.OperationStep {
	return core.OperationStep{
		Operation:       operation,
		FailureBehavior: core.ContinueWorkflow,
		ID:              operation,
	}
}

// NewProtocolOperations creates the list of operations for the IPFS protocol
func NewProtocolOperations(p core.Protocol) []core.Operation {
	return []core.Operation{
		NewRetrieveOperation(p.Context()),
		NewScanOperation(p.Context()),
		NewStoreOperation(p.Context()),
		NewPublishOperation(p.Context()),
		NewConfirmOperation(p.Context()),
		NewPostUploadOperation(p.Context()),
		NewFilePathOperation(p.Context()),
		NewTUSOperationHandler(p),
	}
}

// NewTUSOperationHandler creates the TUS upload operation handler
func NewTUSOperationHandler(p core.Protocol) core.Operation {
	return service.NewTUSOperationHandler(p.Context(), p, handleTUSUpload(p))
}

func (p *Protocol) Operations() []core.Operation {
	return NewProtocolOperations(p)
}

func (p *Protocol) GetProtocolPinModel() any {
	return &pluginDb.IPFSPin{}
}

func (p *Protocol) EncodeFileName(hash core.StorageHash) string {
	return hash.Multihash().B58String()
}

func (p *Protocol) Hash(_ io.Reader, _ uint64) (core.StorageHash, error) {
	return nil, errors.New("not implemented")
}

func (p *Protocol) GetNode() ipfs.IPFSNode {
	p.nodeMutex.RLock()
	defer p.nodeMutex.RUnlock()
	return p.node
}

// RestartNode creates a new IPFS node instance using the factory
// This is useful for picking up new bootstrap peers or other configuration changes
func (p *Protocol) RestartNode() error {
	if p.nodeFactory == nil {
		return errors.New("node factory not initialized")
	}

	p.nodeMutex.Lock()
	defer p.nodeMutex.Unlock()

	// Store reference to old node and clear it first to prevent race conditions
	// where concurrent calls could try to close the same node multiple times
	oldNode := p.node
	p.node = nil

	// Close the old node
	if oldNode != nil {
		if err := oldNode.Close(); err != nil {
			p.Context().Logger().Error("failed to close old node", zap.Error(err))
			// Continue anyway - we can't rollback a close, but we must try to create a new node
			// The system will be in an error state if node creation fails
		}
	}

	// Create a new node using the factory
	newNode, err := p.nodeFactory.CreateNode()
	if err != nil {
		p.Context().Logger().Error("failed to create new node after closing old node", zap.Error(err))
		// Leave p.node as nil - the system is in an error state
		// Caller can retry or handle the error appropriately
		return fmt.Errorf("failed to create new node: %w", err)
	}

	// Update the node reference only after successful creation
	p.node = newNode

	p.Context().Logger().Info("IPFS node restarted successfully")
	return nil
}

func (p *Protocol) GetPeerTracker() *ipfs.BlockRequestTracker {
	// For now, return nil - tracker is managed differently
	// Can be used to access tracker for testing/inspection
	return nil
}

func (p *Protocol) GetMetadataStore() pluginCore.MetadataStore {
	return p.metadataStore
}

// BlockChildren returns the ordered child CIDs of a block.
// Delegates to MetadataStore.
func (p *Protocol) BlockChildren(ctx context.Context, c cid.Cid, max *int) ([]cid.Cid, error) {
	return p.GetMetadataStore().BlockChildren(ctx, c, max)
}

// CanExportCID allows export of any CID. IPFS content is public and
// content-addressed — there are no protocol-level access restrictions
// on reading block data or DAG structure.
func (p *Protocol) CanExportCID(ctx context.Context, cidStr string) (bool, error) {
	return true, nil
}

// BlockSize returns the size of a block in bytes.
// Delegates to MetadataStore.Size.
func (p *Protocol) BlockSize(ctx context.Context, c cid.Cid) (uint64, error) {
	return p.GetMetadataStore().Size(ctx, c)
}

// ResolveDAG resolves the complete block graph rooted at rootCID in a single
// batch SQL query (recursive CTE). Delegates to MetadataStore.
func (p *Protocol) ResolveDAG(ctx context.Context, rootCID cid.Cid) ([]core.DAGBlockNode, error) {
	return p.GetMetadataStore().ResolveDAG(ctx, rootCID)
}

func (p *Protocol) GetNodeFactory() *ipfs.NodeFactory {
	return p.nodeFactory
}

func (p *Protocol) Name() string {
	return internal.ProtocolName
}

func (p *Protocol) DisplayName() string {
	return internal.ProtocolDisplayName
}

func (p *Protocol) GetConfig() config.ProtocolConfig {
	return &pluginConfig.ProtocolConfig{}
}

func NewProtocol() (core.Protocol, []core.ContextBuilderOption, error) {
	proto := &Protocol{}
	var _ds datastore.Batching
	var dsErr error

	opts := core.ContextOptions(
		core.ContextWithStartupFunc(func(ctx core.Context) error {
			cfg := ctx.Config().GetProtocol(internal.ProtocolName).(*pluginConfig.ProtocolConfig)
			proto.pin = core.GetService[core.PinService](ctx, core.PIN_SERVICE)

			ms := store.NewMetadataStore(ctx, proto)
			proto.metadataStore = ms

			// Reclaim-aware dedup: when portal reclaims an upload (last pin released,
			// row soft-deleted, backing artifact reclaimed), clear this protocol's
			// block metadata so a later re-pin can store the CID again instead of
			// being suppressed by the already-pinned dedup gate.
			pevent.OnUploadReclaimed(ctx, ms.HandleUploadReclaimed)

			bd, err := downloader.NewBlockDownloader(ctx, ms, cfg.BlockStore.MaxConcurrentFetches)
			if err != nil {
				return fmt.Errorf("failed to create block downloader: %w", err)
			}

			// Create peer request tracker for probabilistic attribution
			peerTracker := ipfs.NewBlockRequestTracker()

			directBS, err := store.NewBlockStore(ctx, bd, ms, peerTracker)
			if err != nil {
				return fmt.Errorf("failed to create blockstore: %w", err)
			}

			cacheBsOpts := blockstore.DefaultCacheOpts()
			// Two-queue cache is disabled: boxo's tqcache silently skips the
			// underlying store for CIDs already in memory, which would suppress
			// re-storing a block whose metadata was cleared after an upload reclaim.
			// The bloom layer stays for conclusive-negative Has acceleration; stale
			// positive entries are harmless (inconclusive → fall through).
			cacheBsOpts.HasTwoQueueCacheSize = 0

			virtualBS, err := store.NewVirtualBlockStore(ctx, directBS, cacheBsOpts, directBS)
			if err != nil {
				return fmt.Errorf("failed to create virtual blockstore: %w", err)
			}
			proto.virtualBS = virtualBS

			_ds, dsErr = levelds.NewDatastore(filepath.Join(ctx.Config().ConfigDir(), internal.ProtocolName, "p2p"), nil)
			if dsErr != nil {
				ctx.Logger().Fatal("failed to open leveldb datastore", zap.Error(dsErr))
			}
			level := mapLogLevel(cfg.LogLevel)
			ipfsLog.SetAllLoggers(level)

			ctx.Logger().Debug("IPFS log level configured",
				zap.String("log_level", cfg.LogLevel),
				zap.String("mapped_level", level.String()))

			// Create node factory for managing node lifecycle and bootstrap peers
			proto.nodeFactory = ipfs.NewNodeFactory(ctx, cfg, ms, _ds, virtualBS, peerTracker, ms)

			// Create initial node instance
			proto.node, err = proto.nodeFactory.CreateNode()
			if err != nil {
				return fmt.Errorf("failed to create ipfs node: %w", err)
			}

			return nil
		}),
		core.ContextWithExitFunc(func(ctx core.Context) error {
			if proto.node != nil {
				err := proto.node.Close()
				if err != nil {
					return err
				}
			}

			if _ds != nil {
				if err := _ds.Close(); err != nil {
					return err
				}
			}

			return nil
		}),
	)

	return proto, opts, nil
}

func mapLogLevel(level string) ipfsLog.LogLevel {
	switch level {
	case "debug":
		return ipfsLog.LevelDebug
	case "info":
		return ipfsLog.LevelInfo
	case "warn":
		return ipfsLog.LevelWarn
	default:
		return ipfsLog.LevelError
	}
}

// KeyFromCID converts a CID to a datastore key
func KeyFromCID(c cid.Cid) ds.Key {
	return dshelp.MultihashToDsKey(c.Hash())
}

// KeyToCIDString converts a datastore key to CID string, removing leading slash if present
func KeyToCIDString(key ds.Key) string {
	key = ds.NewKey(key.Name())
	m, err := dshelp.DsKeyToMultihash(key)
	if err != nil {
		// Return empty string for invalid keys
		return ""
	}
	keyStr := cid.NewCidV0(m)

	return keyStr.String()
}

// KeyToCIDBinary converts a datastore key to binary CID string for space-efficient storage
func KeyToCIDBinary(key ds.Key) string {
	cidStr := KeyToCIDString(key)
	if cidObj, err := cid.Decode(cidStr); err == nil {
		return string(cidObj.Bytes()) // Use binary representation for space efficiency
	}
	return key.String() // Fallback to string key if not a valid CID
}

func createArchiveProcessorForTUS(uploadFile io.ReadCloser, format contentArchive.Format, proto ProtoNode, logger *core.Logger) (BlockProcessor, error) {
	doneTracker := NewDoneTracker()
	bstore := proto.GetNode().GetBlockstore()

	bs := NewStreamingBlockstoreWithDefaults(logger, bstore, doneTracker, DEFAULT_BLOCK_QUEUE_SIZE)

	archiveDagService := merkledag.NewDAGService(
		// WriteThrough: writes bypass boxo's cache-check gate so packaging writes
		// always reach the blockstore; dedup is owned by the storage facade.
		blockservice.New(bs, offline.Exchange(bs), blockservice.WriteThrough(true)),
	)

	seekableUpload := pluginUpload.NewUniversalReader(uploadFile)

	_, err := seekableUpload.Seek(0, io.SeekStart)
	if err != nil {
		if closeErr := bs.Close(); closeErr != nil && logger != nil {
			logger.Error("Failed to cleanup StreamingBlockstore after seek error", zap.Error(closeErr))
		}
		return nil, fmt.Errorf("failed to seek to start of archive: %w", err)
	}

	extractor, err := contentArchive.NewArchiveExtractor(seekableUpload, format)
	if err != nil {
		if closeErr := bs.Close(); closeErr != nil && logger != nil {
			logger.Error("Failed to cleanup StreamingBlockstore after extractor error", zap.Error(closeErr))
		}
		return nil, fmt.Errorf("failed to create archive extractor: %w", err)
	}

	nodeGenerator := contentUnixFS.NewUnixFSNodeGenerator(
		contentUnixFS.WithUnixFSNodeDAGService(archiveDagService),
		contentUnixFS.WithUnixFSNodeBlockstore(bs),
	)

	streamProcessor := pluginUpload.NewStreamingProcessor(
		nodeGenerator,
		archiveDagService,
		bs,
		logger,
	)

	return NewArchiveBlockProcessor(proto.Context(), bs, extractor, streamProcessor, logger, doneTracker)
}

// createFileProcessorForTUS creates a single-file processor. ctx carries the
// uploading user's identity so packaging writes (UnixFS generator, DAG service
// adds against the node blockstore) are attributed to the user's space.
func createFileProcessorForTUS(ctx context.Context, uploadFile io.ReadCloser, proto ProtoNode, logger *core.Logger) (BlockProcessor, error) {
	doneTracker := NewDoneTracker()
	bstore := proto.GetNode().GetBlockstore()
	dagService := proto.GetNode().DagService()

	// The UnixFS generator's DAG builder writes nodes with context.TODO(); wrap
	// the service so every packaged-block write carries the uploading user's
	// identity into block storage.
	if userID, ok := pc.GetUploadUser(ctx); ok && userID > 0 {
		dagService = newIdentityDagService(dagService, userID)
	}

	// Create streaming blockstore with defaults
	bs := NewStreamingBlockstoreWithDefaults(logger, bstore, doneTracker, DEFAULT_BLOCK_QUEUE_SIZE)

	// Create UnixFS node generator
	nodeGenerator := contentUnixFS.NewUnixFSNodeGenerator(
		contentUnixFS.WithUnixFSNodeDAGService(dagService),
		contentUnixFS.WithUnixFSNodeBlockstore(bs),
	)

	// Create file block processor (not archive processor)
	// The upload reader from TUS is already seekable (TUSUploadReader implements io.ReadSeekCloser),
	// so use NewSeekableReader which detects that and avoids buffering the entire file.
	return NewFileBlockProcessorWithDefaults(ctx, bs, pluginUpload.NewSeekableReader(uploadFile), dagService, nodeGenerator, logger, doneTracker)
}
