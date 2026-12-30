package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/avast/retry-go/v5"
	"github.com/gammazero/workerpool"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pluginConfig "go.lumeweb.com/portal-plugin-ipfs/internal/config"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	"go.lumeweb.com/portal/core"
	"go.uber.org/zap"
)

const (
	maxRetries = 3 // Max retries for block processing
)

// blockJob represents a unit of work for processing a block.
type blockJob struct {
	Block blocks.Block
}

// reset clears all fields to prepare for reuse
func (j *blockJob) reset() {
	j.Block = nil
}

// blockJobPool is a pool of blockJob instances to reduce allocations.
var blockJobPool = sync.Pool{
	New: func() any {
		return new(blockJob)
	},
}

// resolveWorkerCount determines the number of workers for block processing.
// If ProcessingWorkers is configured > 0, use that.
// Otherwise, default to 2 * NumCPU capped at 16 — this is a conservative starting
// point that works on small VPSes without saturating I/O. Block processing is I/O-bound
// (S3 upload + DB write per block), so the real ceiling is downstream I/O capacity.
// Operators should tune ProcessingWorkers based on their S3/DB throughput.
func resolveWorkerCount(ctx core.Context) int {
	cfg := core.GetProtocolConfig[*pluginConfig.ProtocolConfig](ctx, internal.ProtocolName)

	if cfg.BlockStore.ProcessingWorkers > 0 {
		return cfg.BlockStore.ProcessingWorkers
	}

	workers := 2 * runtime.NumCPU()
	workers = min(max(workers, 4), 16)
	return workers
}

// BlockQueue manages the processing of blocks from a CAR file.
type BlockQueue struct {
	proto       ProtoNode
	logger      *core.Logger
	wp          *workerpool.WorkerPool
	ctx         context.Context
	cancel      context.CancelFunc
	errChan     chan error
	errOnce     sync.Once
	failedCount atomic.Int32
	onPersisted func(cid.Cid)

	// invalidMu guards invalidCIDs: blocks whose bytes failed CID verification.
	// They are excluded from storage, metadata and pins without aborting the
	// workflow; a corrupt root is still caught by the root gate.
	invalidMu   sync.Mutex
	invalidCIDs []cid.Cid
}

// NewBlockQueue creates a new BlockQueue instance.
// requestCtx carries the trace context from the upload request so that
// processBlock spans are children of the upload trace, not root spans.
func NewBlockQueue(coreCtx core.Context, requestCtx context.Context, proto ProtoNode, logger *core.Logger) *BlockQueue {
	ctx, cancel := context.WithTimeout(requestCtx, 30*time.Minute)

	workers := resolveWorkerCount(coreCtx)

	bp := &BlockQueue{
		proto:   proto,
		logger:  logger,
		wp:      workerpool.New(workers),
		ctx:     ctx,
		cancel:  cancel,
		errChan: make(chan error, 1),
	}

	logger.Debug("BlockQueue created", zap.Int("workers", workers))
	return bp
}

// queueBlock submits a block for async processing by the worker pool.
func (bp *BlockQueue) queueBlock(block blocks.Block) error {
	select {
	case <-bp.ctx.Done():
		return bp.ctx.Err()
	default:
	}

	job := blockJobPool.Get().(*blockJob)
	job.Block = block

	bp.wp.Submit(func() {
		defer func() {
			job.reset()
			blockJobPool.Put(job)
		}()

		if bp.ctx.Err() != nil {
			return
		}

		err := bp.processBlock(bp.ctx, job)
		if err != nil && !isContextCanceled(err) {
			bp.logger.Error("Block processing failed",
				zap.Error(err),
				zap.String("CID", job.Block.Cid().String()))
			bp.recordError(err)
		}
	})

	return nil
}

// processBlock processes a single block with retries.
// No bloom filter — CAR files contain unique blocks, so dedup checks
// are pure overhead and false positives can cause silent data loss
// (skipping a block that hasn't actually been stored).
func (bp *BlockQueue) processBlock(ctx context.Context, job *blockJob) error {
	ctx, span := core.TraceMethod(ctx, "BlockQueue.processBlock")
	defer span.End()

	return retry.New(
		retry.Context(ctx),
		retry.Attempts(maxRetries),
		retry.Delay(time.Second),
		retry.DelayType(retry.FixedDelay),
		retry.RetryIf(func(err error) bool {
			return !isContextCanceled(err)
		}),
		retry.OnRetry(func(n uint, err error) {
			bp.logger.Warn("Retrying block processing",
				zap.Error(err),
				zap.Uint("attempt", n+1),
				zap.String("CID", job.Block.Cid().String()))
		}),
	).Do(func() error {
		return bp.processBlockInternal(ctx, job)
	})
}

func (bp *BlockQueue) processBlockInternal(ctx context.Context, job *blockJob) error {
	ctx, span := core.TraceMethod(ctx, "BlockQueue.processBlockInternal")
	defer span.End()

	if err := bp.proto.GetNode().AddBlock(ctx, job.Block); err != nil {
		var invalidErr *store.InvalidBlockError
		if errors.As(err, &invalidErr) {
			// Invalid blocks never reach storage, metadata or pins. Collecting
			// and returning nil keeps the retry wrapper and error recorder quiet —
			// invalid CIDs are reported at end of processing instead.
			bp.collectInvalid(job.Block.Cid())
			return nil
		}
		return fmt.Errorf("failed to add block: %w", err)
	}

	if bp.onPersisted != nil {
		bp.onPersisted(job.Block.Cid())
	}

	return nil
}

// collectInvalid records a verification failure: metric increment, collection,
// and per-block error reporting.
func (bp *BlockQueue) collectInvalid(c cid.Cid) {
	InvalidBlocksTotal.Inc()

	bp.invalidMu.Lock()
	bp.invalidCIDs = append(bp.invalidCIDs, c)
	bp.invalidMu.Unlock()

	bp.logger.Error("Block failed CID verification and was excluded from storage",
		zap.String("CID", c.String()))
}

// snapshotInvalid returns a copy of the collected invalid CIDs.
func (bp *BlockQueue) snapshotInvalid() []cid.Cid {
	bp.invalidMu.Lock()
	defer bp.invalidMu.Unlock()
	return append([]cid.Cid(nil), bp.invalidCIDs...)
}

// recordError records the first critical error and cancels processing.
func (bp *BlockQueue) recordError(err error) {
	bp.failedCount.Add(1)
	bp.errOnce.Do(func() {
		select {
		case bp.errChan <- err:
		default:
		}
		bp.cancel()
	})
}

// ProcessBlocks processes blocks using a BlockProcessor to provide blocks
// and BlockQueue to process them. After all blocks are processed, it flushes
// any buffered metadata through the provided Flusher.
// requestCtx carries the trace context from the upload request so that
// block processing spans chain to the upload trace.
func ProcessBlocks(ctx core.Context, requestCtx context.Context, processor BlockProcessor, flusher store.Flusher) ([]cid.Cid, []cid.Cid, []cid.Cid, error) {
	protoInterface := core.GetProtocol(internal.ProtocolName)
	if protoInterface == nil {
		return nil, nil, nil, fmt.Errorf("protocol %s not found", internal.ProtocolName)
	}
	proto, ok := protoInterface.(ProtoNode)
	if !ok {
		return nil, nil, nil, fmt.Errorf("protocol has unexpected type, expected ProtoNode")
	}
	logger := ctx.Logger()

	bp := NewBlockQueue(ctx, requestCtx, proto, logger)
	if bp == nil {
		return nil, nil, nil, fmt.Errorf("failed to create block queue")
	}
	defer bp.release()

	// If the processor exposes a StreamingBlockstore, wire up the persistence
	// callback so Done() is only called after the block is actually in the database.
	if sbs, ok := processor.(interface{ GetStreamingBlockstore() StreamingBlockstore }); ok {
		streamingBs := sbs.GetStreamingBlockstore()
		bp.onPersisted = func(c cid.Cid) {
			streamingBs.MarkBlockPersisted(c)
		}
	}

	// Read blocks from processor and submit to worker pool.
	// Submit() is non-blocking — the pool handles concurrency internally.
	for {
		block, err := processor.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to get next block: %w", err)
		}

		if err := bp.queueBlock(block); err != nil {
			if !isContextCanceled(err) {
				return nil, nil, nil, fmt.Errorf("failed to queue block %s: %w", block.Cid().String(), err)
			}
			break
		}

		// Only call processor.Done() for processors that don't use StreamingBlockstore
		// (e.g., CARBlockProcessor). For archive/file processors, Done() is called
		// by the onPersisted callback after the block is actually persisted.
		if bp.onPersisted == nil {
			processor.Done(block.Cid())
		}
	}

	// Wait for all queued work to complete
	bp.wp.StopWait()

	// Detach from bp.ctx so the flush survives a processing failure: metadata
	// for already-processed blocks must persist, or their S3 uploads orphan.
	if flusher != nil {
		if err := flusher.Flush(core.DetachContext(bp.ctx)); err != nil {
			return nil, nil, nil, fmt.Errorf("failed to flush metadata: %w", err)
		}
	}

	// Report verification failures collected during processing, then exclude
	// those CIDs from the done set so they never reach reservations, pins, or
	// upload processing. CAR processors mark Done at queue time; archive/file
	// processors mark it only after successful persistence, so the filter is a
	// no-op for them.
	invalid := bp.snapshotInvalid()
	if len(invalid) > 0 {
		logger.Error("Blocks failed CID verification during upload",
			zap.Int("count", len(invalid)),
			zap.Strings("cids", cidStrings(invalid)))
	}

	// Check for errors
	select {
	case err := <-bp.errChan:
		return nil, nil, nil, fmt.Errorf("block processing failed: %w", err)
	default:
	}

	if err := bp.ctx.Err(); err != nil && !isContextCanceled(err) {
		return nil, nil, nil, fmt.Errorf("block processing failed: %w", err)
	}

	return filterOutInvalid(processor.GetDoneCIDs(), invalid), processor.Roots(), invalid, nil
}

// filterOutInvalid removes invalid CIDs from the done set.
func filterOutInvalid(done []cid.Cid, invalid []cid.Cid) []cid.Cid {
	if len(invalid) == 0 {
		return done
	}
	skip := make(map[string]struct{}, len(invalid))
	for _, c := range invalid {
		skip[c.String()] = struct{}{}
	}
	out := make([]cid.Cid, 0, len(done))
	for _, c := range done {
		if _, bad := skip[c.String()]; !bad {
			out = append(out, c)
		}
	}
	return out
}

// cidStrings renders CIDs for logging.
func cidStrings(cids []cid.Cid) []string {
	out := make([]string, 0, len(cids))
	for _, c := range cids {
		out = append(out, c.String())
	}
	return out
}

// release releases the resources used by the BlockQueue.
func (bp *BlockQueue) release() {
	bp.cancel()
	bp.wp.Stop()
}

// isContextCanceled checks if the context has been canceled.
func isContextCanceled(err error) bool {
	return err == context.Canceled || err == context.DeadlineExceeded
}
