// package downloader contains a cache for downloading blocks from a renterd node.
// A cache limits the number of in-flight requests to avoid overloading the
// node and caches blocks to avoid redundant downloads.
package downloader

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	format "github.com/ipfs/go-ipld-format"
	"github.com/samber/lo"
	pluginCore "go.lumeweb.com/portal-plugin-ipfs/core"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/store"
	"go.lumeweb.com/portal/core"
	"go.opentelemetry.io/otel/attribute"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"
)

const (
	failedDownloadBackoff = 30 * time.Second

	downloadPriorityLow downloadPriority = iota + 1
	downloadPriorityMedium
	downloadPriorityHigh
	downloadPriorityMax
)

type (
	downloadPriority int8

	blockResponse struct {
		ch  chan struct{}
		b   []byte
		err error

		cid            cid.Cid
		priority       downloadPriority
		prefetchOrigin bool
		index          int
		timestamp      time.Time
		log            *core.Logger
		clientIP       string
		ctx            context.Context

		mu sync.Mutex // protects ch, b, and err fields
	}

	priorityQueue []*blockResponse

	// BlockDownloaderDefault is a cache for downloading blocks from a renterd node.
	// It limits the number of in-flight requests to avoid overloading the node
	// and caches blocks to avoid redundant downloads.
	//
	// For UnixFS nodes, it also prefetches linked blocks.
	BlockDownloaderDefault struct {
		ctx     core.Context
		store   pluginCore.MetadataStore
		proto   core.StorageProtocol
		storage core.StorageService
		log     *core.Logger

		mu               sync.Mutex // protects the fields below
		cond             sync.Cond
		inflight         map[string]*blockResponse
		failedUntil      map[string]time.Time
		lastFailurePrune time.Time
		queue            *priorityQueue
	}
)

func (dp downloadPriority) String() string {
	switch dp {
	case downloadPriorityLow:
		return "low"
	case downloadPriorityMedium:
		return "medium"
	case downloadPriorityHigh:
		return "high"
	case downloadPriorityMax:
		return "max"
	default:
		panic("invalid download priority")
	}
}

func (h priorityQueue) Len() int { return len(h) }

func (h priorityQueue) Less(i, j int) bool {
	if h[i].priority != h[j].priority {
		return h[i].priority > h[j].priority
	}
	return h[i].timestamp.Before(h[j].timestamp)
}

func (h priorityQueue) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *priorityQueue) Push(t any) {
	n := len(*h)
	task := t.(*blockResponse)
	task.index = n
	*h = append(*h, task)
}

func (h *priorityQueue) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	item.index = -1 // for safety
	*h = old[0 : n-1]
	return item
}

var _ heap.Interface = &priorityQueue{}

func (br *blockResponse) block(ctx context.Context, c cid.Cid) (blocks.Block, error) {
	ctx, span := core.TraceMethod(ctx, "blockResponse.block",
		core.WithAttributes(attribute.String("cid", c.String())))
	defer span.End()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-br.ch:
	}

	br.mu.Lock()
	defer br.mu.Unlock()

	if br.err != nil {
		return nil, br.err
	}

	br.log.Debug("resolved block", zap.String("CID", c.String()))

	return blocks.NewBlockWithCid(br.b, c)
}

func (bd *BlockDownloaderDefault) downloadBlockData(ctx context.Context, c cid.Cid, clientIP string) ([]byte, error) {
	ctx, span := core.TraceMethod(ctx, "BlockDownloaderDefault.downloadBlockData",
		core.WithAttributes(attribute.String("cid", c.String())))
	defer span.End()

	blockBuf := bytes.NewBuffer(make([]byte, 0, 2<<20))

	bd.log.Debug("Trying to download block", zap.String("CID", c.String()))
	object, err := bd.storage.DownloadObjectWithOptions(ctx, bd.proto, internal.NewIPFSHash(c), core.StorageDownloadWithSkipMetadataCheck(true))
	if err != nil {
		return nil, fmt.Errorf("failed to download block: %w", err)
	}

	// Ensure the object is always closed, even on later errors.
	defer func() {
		if cerr := object.Close(); cerr != nil {
			bd.log.Error("failed to close object", zap.Error(cerr))
		}
	}()

	_, err = io.Copy(blockBuf, object)
	if err != nil {
		return nil, fmt.Errorf("failed to read block: %w", err)
	}

	// Verification mirrors ingest's hash registry; unregistered algorithms fail
	// closed. A mismatch means the stored artifact diverged from its CID: mark
	// the block degraded (not-ready → BlockExists not-found → serving refused)
	// and return DegradedBlockError. Unverified bytes are never returned, cached
	// or billed as a download.
	if err := store.VerifyCidData(c, blockBuf.Bytes()); err != nil {
		bd.markDegraded(c, err)
		return nil, &store.DegradedBlockError{Cid: c, Err: err}
	}

	// Note: Download emission is handled by BlockStore.Get which has access to
	// upload information and can properly attribute downloads to uploads

	return blockBuf.Bytes(), nil
}

// markDegraded records a serve-path verification failure: the block leaves the
// verified-only canonical set (Ready=false → BlockExists not-found → serving
// refused). Marking failures are logged but never mask the verification error —
// the diverged bytes stay unservable either way.
func (bd *BlockDownloaderDefault) markDegraded(c cid.Cid, verifyErr error) {
	log := bd.log.Named("markDegraded").With(zap.Stringer("cid", c))
	store.DegradedBlocksTotal.Inc()

	if err := bd.store.MarkBlockReady(c, false); err != nil {
		log.Warn("failed to mark diverged block not-ready",
			zap.Error(verifyErr), zap.Error(err))
		return
	}
	log.Warn("block marked degraded; serving refused", zap.Error(verifyErr))
}

func (bd *BlockDownloaderDefault) queueRelated(ctx context.Context, c cid.Cid) {
	ctx, span := core.TraceMethod(ctx, "BlockDownloaderDefault.queueRelated",
		core.WithAttributes(attribute.String("cid", c.String())))
	defer span.End()

	log := bd.log.Named("queueRelated").With(zap.Stringer("cid", c))

	// Log context state before DB queries. ctx is created via DetachContext
	// (context.WithoutCancel) and should never be cancelled. If ctx.Err() is
	// non-nil here, the detached context was somehow cancelled before we
	// even started — indicating a bug in context propagation. If ctx.Err()
	// is nil but BlockSiblings returns context.Canceled below, it points to
	// a GORM PrepareStmt race condition cross-contaminating the error from
	// a different goroutine's cancelled context.
	if ctxErr := ctx.Err(); ctxErr != nil {
		log.Warn("queueRelated called with already-cancelled detached context",
			zap.Error(ctxErr))
	}

	siblings, err := bd.store.BlockSiblings(ctx, c, 64)
	if err != nil {
		log.Error("failed to get block siblings",
			zap.Error(err),
			zap.NamedError("ctxErr", ctx.Err()))
		return
	}

	children, err := bd.store.BlockChildren(ctx, c, lo.ToPtr(64))
	if err != nil {
		log.Error("failed to get block children",
			zap.Error(err),
			zap.NamedError("ctxErr", ctx.Err()))
		return
	}

	bd.mu.Lock()
	defer bd.mu.Unlock()

	for _, sibling := range siblings {
		// check if the block exists in the store
		err = bd.store.BlockExists(ctx, sibling)
		if err != nil {
			continue
		}

		// Prefetch downloads use empty client IP to distinguish from user-initiated downloads
		// This allows quota tracking to differentiate between foreground and background traffic
		if _, ok := bd.queueBlock(ctx, sibling, downloadPriorityMedium, ""); ok {
			log.Debug("queued sibling", zap.Stringer("sibling", sibling))
		}
	}

	for _, child := range children {
		// check if the block exists in the store
		err = bd.store.BlockExists(ctx, child)
		if err != nil {
			continue
		}

		// Prefetch downloads use empty client IP to distinguish from user-initiated downloads
		// This allows quota tracking to differentiate between foreground and background traffic
		if _, ok := bd.queueBlock(ctx, child, downloadPriorityLow, ""); ok {
			log.Debug("queued child", zap.Stringer("child", child))
		}
	}
}

func (bd *BlockDownloaderDefault) doDownloadTask(task *blockResponse, log *zap.Logger) {
	start := time.Now()
	log = log.Named("doDownloadTask").With(zap.Stringer("cid", task.cid), zap.Stringer("priority", task.priority))

	// Use DetachContext to preserve trace context while preventing cancellation
	// from the original request. This connects the download spans (including
	// the renterd HTTP call) to the parent trace, making the full download
	// chain visible in Tempo.
	ctx, cancel := context.WithTimeout(core.DetachContext(task.ctx), time.Minute)
	defer cancel()

	buf, err := bd.downloadBlockData(ctx, task.cid, task.clientIP)

	task.mu.Lock()
	defer task.mu.Unlock()

	if err != nil {
		log.Error("failed to download block", zap.Error(err))
		task.err = err
	} else {
		log.Debug("block downloaded", zap.Int("size", len(buf)), zap.Duration("elapsed", time.Since(start)))
		task.b = buf
	}
	close(task.ch)

	if err == nil && task.priority >= downloadPriorityHigh {
		go bd.queueRelated(core.DetachContext(task.ctx), task.cid)
	}
}

func (bd *BlockDownloaderDefault) downloadWorker(n int) {
	log := bd.log.Named("worker").With(zap.Int("id", n))
	for {
		bd.mu.Lock()
		for bd.queue.Len() == 0 {
			bd.cond.Wait()
		}

		// pop the highest priority task from the queue
		task := heap.Pop(bd.queue).(*blockResponse)
		bd.mu.Unlock() // unlock the mutex before doing the download

		// download the block
		log := log.With(zap.Stringer("cid", task.cid), zap.Stringer("priority", task.priority))
		log.Debug("popped task from queue")
		bd.doDownloadTask(task, log)

		// Remove the task from inflight and suppress immediate retries after
		// failed fetches so a missing block cannot amplify storage/network load.
		bd.mu.Lock()
		key := cidKey(task.cid)
		delete(bd.inflight, key)
		bd.finalizeDownload(task, key, time.Now())
		bd.mu.Unlock()
	}
}

// finalizeDownload applies the missing-CID cooldown after a task completes. A
// prefetch-origin failure arms the backoff (even if a concurrent foreground Get
// upgraded the task's priority); a successful fetch clears any stale entry so a
// block that becomes available again within the window is no longer suppressed.
func (bd *BlockDownloaderDefault) finalizeDownload(task *blockResponse, key string, now time.Time) {
	if task.err != nil {
		if task.prefetchOrigin {
			recordDownloadFailure(bd.failedUntil, key, task.err, now)
		}
		return
	}
	delete(bd.failedUntil, key)
}

func recordDownloadFailure(failedUntil map[string]time.Time, key string, err error, now time.Time) {
	var notFound format.ErrNotFound
	if err != nil && errors.As(err, &notFound) {
		failedUntil[key] = now.Add(failedDownloadBackoff)
	}
}

func (bd *BlockDownloaderDefault) queueBlock(ctx context.Context, c cid.Cid, priority downloadPriority, clientIP string) (*blockResponse, bool) {
	ctx, span := core.TraceMethod(ctx, "BlockDownloaderDefault.queueBlock",
		core.WithAttributes(attribute.String("cid", c.String())))
	defer span.End()

	key := cidKey(c)
	if priority < downloadPriorityHigh {
		now := time.Now()
		if now.Sub(bd.lastFailurePrune) >= failedDownloadBackoff {
			pruneExpiredFailures(bd.failedUntil, now)
			bd.lastFailurePrune = now
		}
		if until, ok := bd.failedUntil[key]; ok {
			if remaining := time.Until(until); remaining > 0 {
				resp := &blockResponse{
					cid: c, ch: make(chan struct{}), err: fmt.Errorf("block download backoff active for %s (retry in %s)", c, remaining.Round(time.Millisecond)), log: bd.log,
				}
				close(resp.ch)
				return resp, false
			}
			delete(bd.failedUntil, key)
		}
	}

	resp, ok := bd.inflight[key]
	if ok {
		if resp.priority < priority {
			resp.priority = priority
			// Only call heap.Fix if the task is still in the queue (index >= 0)
			if resp.index >= 0 {
				heap.Fix(bd.queue, resp.index)
			}
		}
		// Upgrade from anonymous/prefetch to user-initiated download when possible.
		if resp.clientIP == "" && clientIP != "" {
			resp.clientIP = clientIP
		}
		return resp, false
	}

	resp = &blockResponse{
		cid: c,

		priority:  priority,
		timestamp: time.Now(),

		ch:       make(chan struct{}),
		log:      bd.log,
		clientIP: clientIP,
		ctx:      ctx,
	}
	if priority < downloadPriorityHigh {
		resp.prefetchOrigin = true
	}
	bd.inflight[cidKey(c)] = resp
	heap.Push(bd.queue, resp)
	bd.cond.Signal()
	return resp, true
}

func pruneExpiredFailures(failedUntil map[string]time.Time, now time.Time) {
	for key, until := range failedUntil {
		if !now.Before(until) {
			delete(failedUntil, key)
		}
	}
}

// Get returns a block by CID.
func (bd *BlockDownloaderDefault) Get(ctx context.Context, c cid.Cid) (blocks.Block, error) {
	ctx, span := core.TraceMethod(ctx, "BlockDownloaderDefault.Get",
		core.WithAttributes(attribute.String("cid", c.String())))
	defer span.End()

	// Check context before doing any work
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	// check if the block exists in the store
	err := bd.store.BlockExists(ctx, c)
	if err != nil {
		return nil, err
	}

	// Get client IP from context before locking
	clientIP := pc.GetClientIP(ctx)

	bd.mu.Lock()

	bd.log.Debug("queuing block", zap.String("CID", c.String()))
	resp, _ := bd.queueBlock(ctx, c, downloadPriorityMax, clientIP)
	bd.mu.Unlock()
	bd.log.Debug("waiting on queued block", zap.String("CID", c.String()))
	return resp.block(ctx, c)
}

func cidKey(c cid.Cid) string {
	return cid.NewCidV1(c.Type(), c.Hash()).String()
}

var _ pluginCore.BlockDownloader = (*BlockDownloaderDefault)(nil)

// NewBlockDownloader creates a new BlockDownloaderDefault.
func NewBlockDownloader(ctx core.Context, store pluginCore.MetadataStore, workers int) (*BlockDownloaderDefault, error) {
	log := ctx.Logger()

	proto, ok := core.GetProtocol(internal.ProtocolName).(core.StorageProtocol)
	if !ok {
		return nil, fmt.Errorf("protocol not found: %s", internal.ProtocolName)
	}

	storage := core.GetService[core.StorageService](ctx, core.STORAGE_SERVICE)
	if storage == nil {
		return nil, fmt.Errorf("storage service not found: %s", core.STORAGE_SERVICE)
	}

	bd := &BlockDownloaderDefault{
		ctx:     ctx,
		store:   store,
		proto:   proto,
		log:     log,
		storage: storage,

		inflight:    make(map[string]*blockResponse),
		failedUntil: make(map[string]time.Time),
		queue:       &priorityQueue{},
	}
	bd.cond.L = &bd.mu
	heap.Init(bd.queue)
	for i := 0; i < workers; i++ {
		go bd.downloadWorker(i)
	}
	return bd, nil
}
