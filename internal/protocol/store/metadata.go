package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"
	format "github.com/ipfs/go-ipld-format"
	"github.com/samber/lo"
	"go.lumeweb.com/ipfs-content/dagnode"
	pluginCore "go.lumeweb.com/portal-plugin-ipfs/core"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	pluginDb "go.lumeweb.com/portal-plugin-ipfs/internal/db"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/encoding"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol/ipfs"
	"go.lumeweb.com/portal/core"
	"go.lumeweb.com/portal/db"
	"go.lumeweb.com/portal/db/models"
	pevent "go.lumeweb.com/portal/event"
	"go.uber.org/zap"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var _ pluginCore.MetadataStore = (*MetadataStoreDefault)(nil)

// reclaimMetadataClearTimeout bounds the metadata-clear work triggered by a
// portal reclaim event so a stalled query cannot hang the reclaim cron worker.
const reclaimMetadataClearTimeout = time.Minute

type (
	MetadataStoreDefault struct {
		ctx    core.Context
		proto  ProtoNode
		upload core.UploadService
		logger *core.Logger
		db     *gorm.DB
	}
)

type ProtoNode interface {
	GetNode() ipfs.IPFSNode
}

// preparedBlock holds a PinnedBlock with its pre-extracted UnixFS metadata.
// Extracting metadata outside the transaction reduces tx hold time — the
// protobuf parse is pure CPU work that doesn't need the DB lock.
type preparedBlock struct {
	block      pluginCore.PinnedBlock
	unixfsNode *pluginDb.UnixFSNode // nil if not a UnixFS node
}

// Pin adds a block to the store.
func (s *MetadataStoreDefault) Pin(ctx context.Context, b pluginCore.PinnedBlock) error {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.Pin")
	defer span.End()

	b.Cid = encoding.NormalizeCid(b.Cid)
	b.Links = lo.Uniq(lo.Map(b.Links, func(link cid.Cid, _ int) cid.Cid {
		return encoding.NormalizeCid(link)
	}))

	// Pre-extract UnixFS metadata outside the transaction
	pb := preparedBlock{block: b}
	if node, err := ExtractNodeMetadata(s.logger, b); err == nil {
		pb.unixfsNode = node
	}

	return db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		// Ensure child block rows exist before looking them up.
		// In BatchPin this is done once for the whole batch; here we
		// do it per-block since Pin is the single-block path.
		if err := ensureChildBlocks(tx, pb); err != nil {
			_ = tx.AddError(err)
			return tx
		}
		if err := s.pinPreparedBlockInTx(tx, pb); err != nil {
			_ = tx.AddError(err)
			return tx
		}
		return tx
	})
}

// BatchPin pins multiple blocks in a single database transaction,
// reducing per-block transaction overhead for bulk uploads.
func (s *MetadataStoreDefault) BatchPin(ctx context.Context, pinnedBlocks []pluginCore.PinnedBlock) error {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.BatchPin")
	defer span.End()

	s.logger.Debug("batch pinning blocks", zap.Int("count", len(pinnedBlocks)))

	// Normalize CIDs and pre-extract UnixFS metadata outside the transaction.
	// This keeps the CPU-bound protobuf parsing out of the DB lock scope.
	prepared := make([]preparedBlock, len(pinnedBlocks))
	for i := range pinnedBlocks {
		pinnedBlocks[i].Cid = encoding.NormalizeCid(pinnedBlocks[i].Cid)
		pinnedBlocks[i].Links = lo.Uniq(lo.Map(pinnedBlocks[i].Links, func(link cid.Cid, _ int) cid.Cid {
			return encoding.NormalizeCid(link)
		}))

		prepared[i] = preparedBlock{block: pinnedBlocks[i]}
		if node, err := ExtractNodeMetadata(s.logger, pinnedBlocks[i]); err == nil {
			prepared[i].unixfsNode = node
		}
	}

	// Collect all unique child CIDs across the batch for bulk operations.
	childCIDSet := make(map[string]cid.Cid)
	for _, pb := range prepared {
		for _, link := range pb.block.Links {
			childCIDSet[string(link.Bytes())] = link
		}
	}

	return db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		// Bulk ensure child block rows exist (placeholder with Ready=false).
		// ON CONFLICT DO NOTHING preserves existing rows — whether Ready=true
		// (already pinned by this or another upload) or Ready=false (placeholder
		// from a previous batch). This is equivalent to the per-link FirstOrCreate
		// but avoids N SELECT+INSERT round-trips.
		if err := ensureChildBlocksFromSet(tx, childCIDSet); err != nil {
			_ = tx.AddError(err)
			return tx
		}

		for _, pb := range prepared {
			if err := s.pinPreparedBlockInTx(tx, pb); err != nil {
				_ = tx.AddError(err)
				return tx
			}
		}
		s.logger.Debug("batch pin completed", zap.Int("count", len(pinnedBlocks)))
		return tx
	})
}

// pinPreparedBlockInTx pins a single block within an existing transaction.
// UnixFS metadata must be pre-extracted (via preparedBlock) before calling this.
// No nested RetryableTransaction calls — the caller's transaction provides
// the retry boundary. Name resolution is deferred to ProcessMissingUnixFSNames().
func (s *MetadataStoreDefault) pinPreparedBlockInTx(tx *gorm.DB, pb preparedBlock) error {
	b := pb.block

	// Insert or update the parent block
	parentBlock := pluginDb.IPFSBlock{
		CID:              b.Cid.Bytes(),
		Size:             b.Size,
		LastAnnouncement: nil,
		Ready:            true,
	}

	result := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "cid"}},
		DoUpdates: clause.AssignmentColumns([]string{"updated_at", "size", "ready"}),
	}).Create(&parentBlock)
	if result.Error != nil {
		return fmt.Errorf("failed to insert/update block: %w", result.Error)
	}

	// GORM does not populate the auto-increment ID on the ON CONFLICT DO UPDATE
	// path (MySQL: LAST_INSERT_ID() only returns on INSERT, not UPDATE). When a
	// block was previously created as a placeholder by ensureChildBlocksFromSet
	// and is now being pinned, the upsert hits the update path and parentBlock.ID
	// remains 0. Query the row to get the actual ID.
	if parentBlock.ID == 0 {
		if err := tx.Where("cid = ?", b.Cid.Bytes()).First(&parentBlock).Error; err != nil {
			return fmt.Errorf("failed to find block after upsert: %w", err)
		}
	}

	// Write pre-extracted UnixFS metadata if applicable
	if pb.unixfsNode != nil {
		pb.unixfsNode.BlockID = parentBlock.ID

		// Name resolution is deferred to ProcessMissingUnixFSNames(),
		// which runs after all blocks are processed. Resolving names
		// during Pin() would require an S3 read + DAG decode of the
		// parent block per child — expensive in the hot path and
		// unnecessary since the post-upload pass already handles it.

		result := tx.Clauses(clause.OnConflict{
			Columns: []clause.Column{{Name: "block_id"}},
			DoUpdates: clause.Assignments(map[string]any{
				"name":       pb.unixfsNode.Name,
				"type":       pb.unixfsNode.Type,
				"block_size": pb.unixfsNode.BlockSize,
				"child_cid":  pb.unixfsNode.ChildCID,
				"updated_at": time.Now(),
			}),
		}).Create(pb.unixfsNode)
		if result.Error != nil {
			return fmt.Errorf("failed to insert/update UnixFS node: %w", result.Error)
		}
	}

	// Process links — child blocks are already ensured by BatchPin's bulk INSERT.
	// We still need to look up their IDs for the linked_block rows.
	for i, link := range b.Links {
		var childBlock pluginDb.IPFSBlock
		result := tx.Where(&pluginDb.IPFSBlock{
			CID: link.Bytes(),
		}).First(&childBlock)
		if result.Error != nil {
			return fmt.Errorf("failed to find child block: %w", result.Error)
		}

		linkedBlock := pluginDb.IPFSLinkedBlock{
			ParentID:  parentBlock.ID,
			ChildID:   childBlock.ID,
			LinkIndex: i,
		}

		result = tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "parent_id"}, {Name: "child_id"}, {Name: "link_index"}},
			DoNothing: true,
		}).Create(&linkedBlock)
		if result.Error != nil {
			return fmt.Errorf("failed to insert linked block: %w", result.Error)
		}

		// Adopt orphaned linked blocks: if the INSERT was a no-op (RowsAffected == 0),
		// the link already exists with this parent. But if there's also an orphan row
		// (parent_id IS NULL) for this child, adopt it. Skip this if we just created
		// the link — the new row already has the correct parent_id.
		if result.RowsAffected == 0 {
			result = tx.Model(&pluginDb.IPFSLinkedBlock{}).
				Where("child_id = ? AND parent_id IS NULL", childBlock.ID).
				Update("parent_id", parentBlock.ID)
			if result.Error != nil {
				return fmt.Errorf("failed to update linked block: %w", result.Error)
			}
		}
	}

	return nil
}

// ensureChildBlocks ensures child block rows exist for a single preparedBlock.
// Used by Pin (single-block path). BatchPin uses ensureChildBlocksFromSet instead.
func ensureChildBlocks(tx *gorm.DB, pb preparedBlock) error {
	if len(pb.block.Links) == 0 {
		return nil
	}
	childCIDSet := make(map[string]cid.Cid, len(pb.block.Links))
	for _, link := range pb.block.Links {
		childCIDSet[string(link.Bytes())] = link
	}
	return ensureChildBlocksFromSet(tx, childCIDSet)
}

// ensureChildBlocksFromSet bulk-inserts placeholder rows for child blocks that
// don't yet exist. ON CONFLICT DO NOTHING preserves existing rows — whether
// Ready=true (already pinned by this or another upload) or Ready=false
// (placeholder from a previous batch). This replaces the per-link
// FirstOrCreate with a single bulk INSERT, avoiding N SELECT+INSERT round-trips.
func ensureChildBlocksFromSet(tx *gorm.DB, childCIDSet map[string]cid.Cid) error {
	if len(childCIDSet) == 0 {
		return nil
	}
	childBlocks := make([]pluginDb.IPFSBlock, 0, len(childCIDSet))
	for _, c := range childCIDSet {
		childBlocks = append(childBlocks, pluginDb.IPFSBlock{
			CID:   c.Bytes(),
			Ready: false,
		})
	}
	result := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "cid"}},
		DoNothing: true,
	}).Create(&childBlocks)
	if result.Error != nil {
		return fmt.Errorf("failed to ensure child blocks: %w", result.Error)
	}
	return nil
}

func (s *MetadataStoreDefault) resolveNameFromParentWithBlock(ctx context.Context, childCid cid.Cid, childBlock *pluginDb.IPFSBlock, tx *gorm.DB) (string, error) {
	childCid = encoding.NormalizeCid(childCid)

	s.logger.Debug("Resolving name from parent",
		zap.Stringer("child_cid", childCid),
		zap.Uint("child_block_id", childBlock.ID))

	// Find the linked block relationship using the child block ID
	var link pluginDb.IPFSLinkedBlock
	if err := tx.Where("child_id = ?", childBlock.ID).First(&link).Error; err != nil {
		s.logger.Debug("No parent found for node",
			zap.Stringer("child_cid", childCid),
			zap.Error(err))
		return "", fmt.Errorf("no parent found for node: %w", err)
	}

	s.logger.Debug("Found parent link",
		zap.Stringer("child_cid", childCid),
		zap.Uint("parent_id", link.ParentID),
		zap.Uint("child_id", link.ChildID),
		zap.Int("link_index", link.LinkIndex))

	// Get the parent block
	var parentBlock pluginDb.IPFSBlock
	if err := tx.First(&parentBlock, link.ParentID).Error; err != nil {
		s.logger.Debug("Failed to find parent block",
			zap.Stringer("child_cid", childCid),
			zap.Uint("parent_id", link.ParentID),
			zap.Error(err))
		return "", fmt.Errorf("failed to find parent block: %w", err)
	}

	// Parse the parent CID
	parentCid, err := cid.Parse(parentBlock.CID)
	if err != nil {
		s.logger.Debug("Failed to parse parent CID",
			zap.Stringer("child_cid", childCid),
			zap.Error(err))
		return "", fmt.Errorf("failed to parse parent CID: %w", err)
	}

	s.logger.Debug("Successfully parsed parent CID",
		zap.Stringer("child_cid", childCid),
		zap.Stringer("parent_cid", parentCid))

	// Get the parent block data
	// Skip quota check for internal name resolution - this is metadata extraction from already-pinned data
	getCtx := pc.SkipQuotaCheckOption(ctx, true)
	block, err := s.proto.GetNode().GetBlock(getCtx, parentCid)
	if err != nil {
		s.logger.Debug("Failed to get parent block",
			zap.Stringer("child_cid", childCid),
			zap.Stringer("parent_cid", parentCid),
			zap.Error(err))
		return "", fmt.Errorf("failed to get parent block: %w", err)
	}

	s.logger.Debug("Successfully retrieved parent block",
		zap.Stringer("child_cid", childCid),
		zap.Stringer("parent_cid", parentCid))

	// Decode the parent block
	ipldNode, err := encoding.DecodeBlock(ctx, block)
	if err != nil {
		s.logger.Debug("Failed to decode parent block",
			zap.Stringer("child_cid", childCid),
			zap.Stringer("parent_cid", parentCid),
			zap.Error(err))
		return "", fmt.Errorf("failed to decode parent block: %w", err)
	}

	s.logger.Debug("Successfully decoded parent block",
		zap.Stringer("child_cid", childCid),
		zap.Stringer("parent_cid", parentCid))

	// Find the link name that matches the child CID
	s.logger.Debug("Searching for child CID in parent links",
		zap.Stringer("child_cid", childCid),
		zap.Stringer("parent_cid", parentCid),
		zap.Int("parent_link_count", len(ipldNode.Links())))

	for _, _link := range ipldNode.Links() {
		_cid := encoding.NormalizeCid(_link.Cid)
		s.logger.Debug("Checking link",
			zap.Stringer("parent_cid", parentCid),
			zap.Stringer("link_cid", _link.Cid),
			zap.String("link_name", _link.Name))

		if _cid.Equals(childCid) {
			s.logger.Debug("Found matching link name",
				zap.Stringer("child_cid", _cid),
				zap.String("name", _link.Name))
			return _link.Name, nil
		}
	}

	s.logger.Debug("Name not found in parent links",
		zap.Stringer("child_cid", childCid),
		zap.Stringer("parent_cid", parentCid))

	return "", fmt.Errorf("name not found in parent links")
}

// HandleUploadReclaimed clears this protocol's block metadata when portal
// reclaims an upload (its last pin was released and the upload row soft-deleted).
// Without this, the already-pinned dedup gate would suppress re-storing the same
// CID on a later pin: the block row survives reclaim while the backing artifact
// is gone, so fetch-back fails with "object not found". Clearing the metadata
// lets a subsequent re-pin store the block again.
func (s *MetadataStoreDefault) HandleUploadReclaimed(ctx context.Context, e *pevent.UploadReclaimedEvent) error {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.HandleUploadReclaimed")
	defer span.End()

	if e.Protocol != internal.ProtocolName {
		return nil
	}

	// Bound the lookup and the metadata-clear transaction so a stalled query
	// cannot hang the reclaim cron worker; the event context has no deadline.
	ctx, cancel := context.WithTimeout(ctx, reclaimMetadataClearTimeout)
	defer cancel()

	// The upload row is soft-deleted at reclaim time; read it unscoped to recover
	// the CID type needed to reconstruct the block's CID.
	var upload models.Upload
	if err := s.db.WithContext(ctx).Unscoped().Select("id", "hash", "cid_type").
		Where("id = ?", e.UploadID).First(&upload).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// Row already purged; nothing to clear.
			return nil
		}
		return fmt.Errorf("failed to look up reclaimed upload %d: %w", e.UploadID, err)
	}

	c, err := internal.CIDFromHash(upload.Hash, upload.CIDType)
	if err != nil {
		s.logger.Warn("reclaimed upload has an invalid multihash; skipping metadata clear",
			zap.Uint("uploadID", e.UploadID), zap.Error(err))
		return nil
	}
	c = encoding.NormalizeCid(c)

	if err := s.Unpin(ctx, c); err != nil {
		return fmt.Errorf("failed to clear metadata for reclaimed block %s: %w", c, err)
	}

	s.logger.Info("cleared block metadata for reclaimed upload",
		zap.Uint("uploadID", e.UploadID), zap.Stringer("cid", c))
	return nil
}

func (s *MetadataStoreDefault) Unpin(ctx context.Context, c cid.Cid) error {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.Unpin")
	defer span.End()

	c = encoding.NormalizeCid(c)

	return db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		// Find the block to be unpinned
		var block pluginDb.IPFSBlock
		if err := tx.Where("cid = ?", c.Bytes()).First(&block).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				// Block not found, consider it already unpinned
				return tx
			}
			_ = tx.AddError(fmt.Errorf("failed to find block: %w", err))
			return tx
		}

		//
		if err := tx.Where("block_id = ?", block.ID).Delete(&pluginDb.UnixFSNode{}).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to delete UnixFS node: %w", err))
			return tx
		}

		// Hard delete related entries in IPFSLinkedBlock
		if err := tx.Unscoped().Where("parent_id = ? OR child_id = ?", block.ID, block.ID).Delete(&pluginDb.IPFSLinkedBlock{}).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to delete linked blocks: %w", err))
			return tx
		}

		// Hard delete the block itself
		if err := tx.Unscoped().Delete(&block).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to delete block: %w", err))
			return tx
		}

		s.logger.Debug("unpinned and hard deleted block", zap.Stringer("cid", c))
		return tx
	})
}

func (s *MetadataStoreDefault) BlockExists(ctx context.Context, c cid.Cid) error {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.BlockExists")
	defer span.End()

	var block pluginDb.IPFSBlock

	c = encoding.NormalizeCid(c)

	block.CID = c.Bytes()
	block.Ready = true

	if err := db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Where(&block).First(&block)
	}); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return format.ErrNotFound{Cid: c}
		}
		return fmt.Errorf("failed to check block existence: %w", err)
	}

	// If the block is not ready, return format.ErrNotFound
	if !block.Ready {
		return format.ErrNotFound{Cid: c}
	}

	return nil
}
func (s *MetadataStoreDefault) BlockChildren(ctx context.Context, c cid.Cid, max *int) (children []cid.Cid, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.BlockChildren")
	defer core.EndSpanWithErr(span, err)

	c = encoding.NormalizeCid(c)
	query := `
        SELECT b.cid
        FROM ipfs_linked_blocks AS lb
        INNER JOIN ipfs_blocks AS b ON lb.child_id = b.id
        INNER JOIN ipfs_blocks AS p ON lb.parent_id = p.id
        WHERE p.cid = ?
          AND b.ready = 1
        ORDER BY lb.link_index ASC
    `
	args := []any{c.Bytes()}

	if max != nil {
		query += "LIMIT ?"
		args = append(args, *max)
	}

	var rows *sql.Rows
	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		ret := tx.Raw(query, args...)
		if ret.Error == nil {
			rows, err = ret.Rows()
			if err != nil {
				_ = tx.AddError(err)
				return tx
			}
		}

		for rows.Next() {
			var childBytes []byte
			if err = rows.Scan(&childBytes); err != nil {
				_ = tx.AddError(fmt.Errorf("failed to scan child: %w", err))
				return tx
			}
			child, err := cid.Parse(childBytes)
			if err != nil {
				_ = tx.AddError(fmt.Errorf("failed to parse child CID: %w", err))
				return tx
			}
			children = append(children, child)
		}

		return ret
	}); err != nil || rows == nil {
		return nil, fmt.Errorf("failed to query children: %w", err)
	}

	return children, nil
}

func (s *MetadataStoreDefault) BlockSiblings(ctx context.Context, c cid.Cid, max int) (siblings []cid.Cid, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.BlockSiblings")
	defer core.EndSpanWithErr(span, err)

	c = encoding.NormalizeCid(c)
	const query = `
WITH child_blocks AS (
    SELECT lb.parent_id, lb.link_index
    FROM ipfs_linked_blocks AS lb
    INNER JOIN ipfs_blocks AS b ON (lb.child_id = b.id)
    WHERE b.cid = ?
),
future_siblings AS (
    SELECT lb.child_id
    FROM ipfs_linked_blocks AS lb
    INNER JOIN child_blocks AS cb ON (lb.parent_id = cb.parent_id)
    WHERE lb.link_index > cb.link_index
    ORDER BY lb.link_index ASC
    LIMIT ?
)
SELECT b.cid
FROM future_siblings AS fs
INNER JOIN ipfs_blocks AS b ON (b.id = fs.child_id)
WHERE b.ready = true
`
	var rows *sql.Rows

	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		ret := tx.Raw(query, c.Bytes(), max)
		if ret.Error == nil {
			rows, err = ret.Rows()
			if err != nil {
				_ = tx.AddError(err)
				return tx
			}
			defer func(rows *sql.Rows) {
				err = rows.Close()
				if err != nil {
					s.logger.Error("Failed to close rows:", zap.Error(err))
				}
			}(rows)
		}

		for rows.Next() {
			var siblingBytes []byte
			if err := rows.Scan(&siblingBytes); err != nil {
				_ = tx.AddError(fmt.Errorf("failed to scan sibling: %w", err))
			}
			sibling, err := cid.Parse(siblingBytes)
			if err != nil {
				_ = tx.AddError(fmt.Errorf("failed to parse sibling CID: %w", err))
			}
			siblings = append(siblings, sibling)
		}

		return ret
	}); err != nil || rows == nil {
		return nil, fmt.Errorf("failed to query siblings: %w", err)
	}

	return siblings, nil
}

func (s *MetadataStoreDefault) ProvideCIDs(ctx context.Context, since time.Time, limit int) (cids []pluginCore.PinnedCID, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.ProvideCIDs")
	defer core.EndSpanWithErr(span, err)

	var _blocks []pluginDb.IPFSBlock
	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Where("ready = ? AND (last_announcement IS NULL OR last_announcement < ?)", true, since).
			Order("last_announcement ASC").Limit(limit).Find(&_blocks)
	}); err != nil {
		return nil, fmt.Errorf("failed to query: %w", err)
	}

	for _, block := range _blocks {
		c, err := cid.Parse(block.CID)
		if err != nil {
			return nil, fmt.Errorf("failed to parse CID: %w", err)
		}

		lastAnnouncement := time.Unix(0, 0)

		if block.LastAnnouncement != nil {
			lastAnnouncement = *block.LastAnnouncement
		}

		cids = append(cids, pluginCore.PinnedCID{
			CID:              c,
			LastAnnouncement: lastAnnouncement,
		})
	}
	return cids, nil
}

func (s *MetadataStoreDefault) CountPinned(ctx context.Context, since time.Time) (stats pluginCore.PinnedCIDStats, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.CountPinned")
	defer core.EndSpanWithErr(span, err)

	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&pluginDb.IPFSBlock{}).Where("ready = ?", true).Count(&stats.Total)
	}); err != nil {
		return stats, fmt.Errorf("failed to count pinned: %w", err)
	}

	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&pluginDb.IPFSBlock{}).Where("ready = ? AND last_announcement >= ?", true, since).Count(&stats.Announced)
	}); err != nil {
		return stats, fmt.Errorf("failed to count announced: %w", err)
	}

	stats.Pending = stats.Total - stats.Announced
	return stats, nil
}

func (s *MetadataStoreDefault) SetLastAnnouncement(ctx context.Context, cids []cid.Cid, t time.Time) error {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.SetLastAnnouncement")
	defer span.End()

	return db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		for _, c := range cids {

			c = encoding.NormalizeCid(c)

			block := &pluginDb.IPFSBlock{
				CID:   c.Bytes(),
				Ready: true,
			}

			var rowsAffected int64

			if err := db.RetryOnLock(s.db, func(db *gorm.DB) *gorm.DB {
				ret := tx.Model(&block).
					Where(&block).
					Update("last_announcement", t)

				if ret.Error == nil {
					rowsAffected = ret.RowsAffected
				}

				return ret
			}); err != nil {
				_ = tx.AddError(fmt.Errorf("failed to update last announcement for %q: %w", c, err))
				return tx
			}
			if rowsAffected == 0 {
				_ = tx.AddError(fmt.Errorf("no block found with CID %q", c))
				return tx
			}
		}
		return tx
	})
}

func (s *MetadataStoreDefault) Pinned(ctx context.Context, offset, limit int) (roots []cid.Cid, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.Pinned")
	defer core.EndSpanWithErr(span, err)

	var _blocks []pluginDb.IPFSBlock

	if err := db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&pluginDb.IPFSBlock{}).
			Select("cid").
			Where("ready = ?", true).
			Order("id ASC").
			Offset(offset).
			Limit(limit).
			Find(&_blocks)

	}); err != nil {
		s.logger.Error("failed to get pinned blocks", zap.Error(err))
	}

	for _, block := range _blocks {
		root, err := cid.Parse(block.CID)
		if err != nil {
			return nil, fmt.Errorf("failed to parse root cid: %w", err)
		}
		root = encoding.NormalizeCid(root)
		roots = append(roots, root)
	}

	return roots, err
}

func (s *MetadataStoreDefault) Size(ctx context.Context, c cid.Cid) (uint64, error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.Size")
	defer span.End()

	c = encoding.NormalizeCid(c)

	var size uint64
	if err := db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&pluginDb.IPFSBlock{}).
			Select("size").
			Where("cid = ?", c.Bytes()).
			First(&size)
	}); err != nil {
		return 0, fmt.Errorf("failed to query block size: %w", err)
	}

	return size, nil
}

// ResolveDAG resolves the complete block graph rooted at rootCID in a single
// recursive SQL query. It collects all blocks reachable from the root via
// ipfs_linked_blocks, along with their sizes and ordered child CIDs.
//
// The query uses a recursive CTE with UNION (not UNION ALL) to deduplicate
// by block ID, preventing infinite recursion on cycles. Only blocks with
// ready = true are included, matching BlockChildren behavior.
//
// A single query collects both block metadata and parent→child link
// relationships in one result set: the CTE is traversed once, then LEFT
// JOINed to ipfs_linked_blocks and self-joined to dag_blocks for child
// CIDs. Leaf blocks produce rows with NULL child columns.
//
// The results are assembled in Go into []core.DAGBlockNode.
func (s *MetadataStoreDefault) ResolveDAG(ctx context.Context, rootCID cid.Cid) (nodes []core.DAGBlockNode, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.ResolveDAG")
	defer core.EndSpanWithErr(span, err)

	rootCID = encoding.NormalizeCid(rootCID)

	// Single recursive CTE + LEFT JOIN: one traversal, one result set.
	// The CTE collects all ready blocks reachable from the root.
	// The LEFT JOIN to ipfs_linked_blocks gets each block's children;
	// the self-join back to dag_blocks filters to ready children and
	// retrieves their CIDs. Leaf blocks get NULL child columns.
	const dagQuery = `
		WITH RECURSIVE dag_blocks AS (
			SELECT b.id, b.cid, b.size
			FROM ipfs_blocks b
			WHERE b.cid = ? AND b.ready = 1

			UNION

			SELECT child.id, child.cid, child.size
			FROM dag_blocks dag
			INNER JOIN ipfs_linked_blocks lb ON lb.parent_id = dag.id
			INNER JOIN ipfs_blocks child ON child.id = lb.child_id
			WHERE child.ready = 1
		)
		SELECT b.id, b.cid, b.size, child.cid AS child_cid, lb.link_index
		FROM dag_blocks b
		LEFT JOIN ipfs_linked_blocks lb ON lb.parent_id = b.id
		LEFT JOIN dag_blocks child ON child.id = lb.child_id
		ORDER BY b.id, lb.link_index
	`

	type dagRow struct {
		ID        uint64
		CID       []byte
		Size      uint64
		ChildCID  []byte // nil for leaf blocks (no children)
		LinkIndex *int   // nil for leaf blocks
	}

	blockByID := make(map[uint64]core.DAGBlockNode)
	childrenByParent := make(map[uint64][]cid.Cid)
	var orderedIDs []uint64

	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		ret := tx.Raw(dagQuery, rootCID.Bytes())
		if ret.Error != nil {
			_ = tx.AddError(ret.Error)
			return tx
		}
		rows, err := ret.Rows()
		if err != nil {
			_ = tx.AddError(err)
			return tx
		}
		defer rows.Close()

		for rows.Next() {
			var r dagRow
			if scanErr := rows.Scan(&r.ID, &r.CID, &r.Size, &r.ChildCID, &r.LinkIndex); scanErr != nil {
				_ = tx.AddError(fmt.Errorf("failed to scan dag row: %w", scanErr))
				return tx
			}

			// Register the block (dedup by ID — a block with N children appears N times)
			if _, ok := blockByID[r.ID]; !ok {
				nodeCID, err := cid.Parse(r.CID)
				if err != nil {
					_ = tx.AddError(fmt.Errorf("failed to parse block CID: %w", err))
					return tx
				}
				blockByID[r.ID] = core.DAGBlockNode{
					CID:      nodeCID,
					Size:     r.Size,
					Children: []cid.Cid{}, // initialize non-nil for consistency
				}
				orderedIDs = append(orderedIDs, r.ID)
			}

			// If child columns are present, record the parent→child link
			if r.ChildCID != nil && r.LinkIndex != nil {
				childCID, err := cid.Parse(r.ChildCID)
				if err != nil {
					_ = tx.AddError(fmt.Errorf("failed to parse child CID: %w", err))
					return tx
				}
				childrenByParent[r.ID] = append(childrenByParent[r.ID], childCID)
			}
		}
		if rows.Err() != nil {
			_ = tx.AddError(fmt.Errorf("failed to iterate dag rows: %w", rows.Err()))
			return tx
		}

		return tx
	}); err != nil {
		return nil, fmt.Errorf("failed to resolve DAG: %w", err)
	}

	// Assemble the result: one DAGBlockNode per block, with ordered children.
	// Iterate orderedIDs (SQL query order) instead of ranging over blockByID
	// (map iteration is nondeterministic) to produce stable output.
	nodes = make([]core.DAGBlockNode, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		blk := blockByID[id]
		if children, ok := childrenByParent[id]; ok {
			blk.Children = children
		}
		nodes = append(nodes, blk)
	}

	return nodes, nil
}

// ResolveLocalDAG returns the DAG rooted at root when local metadata describes it
// completely, or nil when a block is unsaved or sizeless, its links cannot be checked
// against a decoded record, a root has no record, or children mismatch their links.
func (s *MetadataStoreDefault) ResolveLocalDAG(ctx context.Context, root cid.Cid) (nodes []core.DAGBlockNode, err error) {
	ctx, span := core.TraceMethod(ctx, "MetadataStoreDefault.ResolveLocalDAG")
	defer core.EndSpanWithErr(span, err)

	root = encoding.NormalizeCid(root)

	// Reachability ignores readiness so unsaved placeholders stay visible; UNION (not
	// UNION ALL) dedupes by block id so a cycle cannot recurse forever. ORDER BY makes
	// the first-seen order deterministic for callers asserting node ordering.
	const localGraphQuery = `WITH RECURSIVE reachable AS (
			SELECT b.id FROM ipfs_blocks b WHERE b.cid = ?

			UNION

			SELECT child.id
			FROM reachable r
			INNER JOIN ipfs_linked_blocks lb ON lb.parent_id = r.id
			INNER JOIN ipfs_blocks child ON child.id = lb.child_id
		)
		SELECT b.id, b.cid, b.size, b.ready, u.child_cid, child.cid
		FROM reachable r
		INNER JOIN ipfs_blocks b ON b.id = r.id
		LEFT JOIN ipfs_unixfs_nodes u ON u.block_id = b.id
		LEFT JOIN ipfs_linked_blocks lb ON lb.parent_id = b.id
		LEFT JOIN ipfs_blocks child ON child.id = lb.child_id
		ORDER BY b.id, lb.link_index`

	type blockState struct {
		nodeCID    cid.Cid
		size       uint64
		isRoot     bool
		ready      bool
		childCID   []byte // decoded child list from ipfs_unixfs_nodes; nil with no record
		recorded   map[string]cid.Cid
		childOrder []string
	}

	states := make(map[uint64]*blockState)
	var orderedIDs []uint64

	if err = db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		// A retry re-runs this closure, so accumulators must start empty or the
		// abandoned attempt's rows would survive into the committed snapshot.
		states = make(map[uint64]*blockState)
		orderedIDs = nil

		result := tx.Raw(localGraphQuery, root.Bytes())
		if result.Error != nil {
			_ = tx.AddError(fmt.Errorf("failed to query local graph: %w", result.Error))
			return tx
		}

		rows, rowsErr := result.Rows()
		if rowsErr != nil {
			_ = tx.AddError(rowsErr)
			return tx
		}
		defer rows.Close()

		for rows.Next() {
			var blockID uint64
			var blockCID []byte
			var size uint64
			var ready bool
			var childCID []byte
			var linkedCID []byte
			if rowErr := rows.Scan(&blockID, &blockCID, &size, &ready, &childCID, &linkedCID); rowErr != nil {
				_ = tx.AddError(fmt.Errorf("failed to scan local graph row: %w", rowErr))
				return tx
			}

			state := states[blockID]
			if state == nil {
				nodeCID, castErr := cid.Cast(blockCID)
				if castErr != nil {
					_ = tx.AddError(fmt.Errorf("failed to cast block CID: %w", castErr))
					return tx
				}
				state = &blockState{
					nodeCID:  nodeCID,
					size:     size,
					isRoot:   bytes.Equal(blockCID, root.Bytes()),
					recorded: make(map[string]cid.Cid),
				}
				states[blockID] = state
				orderedIDs = append(orderedIDs, blockID)
			}

			state.ready = ready
			if childCID != nil && state.childCID == nil {
				state.childCID = childCID
			}

			if linkedCID != nil {
				linked, castErr := cid.Cast(linkedCID)
				if castErr != nil {
					_ = tx.AddError(fmt.Errorf("failed to cast linked CID: %w", castErr))
					return tx
				}
				key := encoding.NormalizeCid(linked).String()
				if _, dup := state.recorded[key]; !dup {
					state.recorded[key] = linked
					state.childOrder = append(state.childOrder, key)
				}
			}
		}

		if rowsErr := rows.Err(); rowsErr != nil {
			_ = tx.AddError(rowsErr)
		}
		return tx
	}); err != nil {
		return nil, fmt.Errorf("failed to resolve local DAG: %w", err)
	}

	for _, id := range orderedIDs {
		state := states[id]

		if !state.ready {
			return nil, nil
		}

		if state.size == 0 {
			// Placeholders are inserted without a size and MarkBlockReady updates only
			// the ready column, so such a block has no bytes to reserve or account for.
			return nil, nil
		}

		if len(state.childCID) == 0 {
			// Links with no decoded record behind them cannot be verified, and a root
			// without links or a record has nothing to check it against.
			if len(state.recorded) > 0 || state.isRoot {
				return nil, nil
			}
			continue
		}

		var declared []cid.Cid
		if jsonErr := json.Unmarshal(state.childCID, &declared); jsonErr != nil {
			return nil, fmt.Errorf("failed to decode recorded children: %w", jsonErr)
		}

		claimed := make(map[string]bool, len(declared))
		for _, child := range declared {
			claimed[encoding.NormalizeCid(child).String()] = true
		}

		if len(claimed) != len(state.recorded) {
			return nil, nil
		}
		for childKey := range claimed {
			if _, ok := state.recorded[childKey]; !ok {
				return nil, nil
			}
		}
	}

	nodes = make([]core.DAGBlockNode, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		state := states[id]
		children := make([]cid.Cid, 0, len(state.childOrder))
		for _, key := range state.childOrder {
			children = append(children, state.recorded[key])
		}
		nodes = append(nodes, core.DAGBlockNode{
			CID:      state.nodeCID,
			Size:     state.size,
			Children: children,
		})
	}

	return nodes, nil
}

func (s *MetadataStoreDefault) ProcessMissingUnixFSNames(ctx context.Context, cids []cid.Cid) error {
	// Skip quota check for internal name resolution - this is metadata extraction from already-pinned data
	ctx = pc.SkipQuotaCheckOption(ctx, true)
	for _, c := range cids {
		c = encoding.NormalizeCid(c)

		var unixfsNode pluginDb.UnixFSNode
		var block pluginDb.IPFSBlock

		if err := db.RetryableTransaction(ctx, s.db, func(tx *gorm.DB) *gorm.DB {
			if err := tx.Where("cid = ?", c.Bytes()).First(&block).Error; err != nil {
				_ = tx.AddError(fmt.Errorf("failed to find block for CID %s: %w", c.String(), err))
				return tx
			}

			if err := tx.Where("block_id = ?", block.ID).First(&unixfsNode).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					s.logger.Debug("No UnixFS node found for CID, skipping", zap.Stringer("cid", c))
					return tx // Not a UnixFS node, skip
				}
				_ = tx.AddError(fmt.Errorf("failed to find UnixFS node for CID %s: %w", c.String(), err))
				return tx
			}

			if unixfsNode.Name != "" {
				s.logger.Debug("Name already present, skipping", zap.Stringer("cid", c), zap.String("name", unixfsNode.Name))
				return tx // Name already exists, skip
			}

			name, err := s.resolveNameFromParentWithBlock(ctx, c, &block, tx)
			if err != nil {
				s.logger.Warn("Failed to resolve name for CID, skipping", zap.Stringer("cid", c), zap.Error(err))
				return tx // Failed to resolve, skip
			}

			if err := tx.Model(&unixfsNode).Update("name", name).Error; err != nil {
				_ = tx.AddError(fmt.Errorf("failed to update name for CID %s: %w", c.String(), err))
				return tx
			}

			s.logger.Debug("Successfully backfilled name", zap.Stringer("cid", c), zap.String("name", name))
			return tx
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *MetadataStoreDefault) UpdateUnixFSMetadata(c cid.Cid, metadata any) error {
	c = encoding.NormalizeCid(c)

	unixFSMetadata, ok := metadata.(*pluginDb.UnixFSNode)
	if !ok {
		return fmt.Errorf("metadata is not a UnixFSNode")
	}

	return db.RetryableTransaction(s.ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		var block pluginDb.IPFSBlock
		if err := tx.Where(&pluginDb.IPFSBlock{CID: c.Bytes()}).First(&block).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to find block: %w", err))
			return tx
		}

		unixFSMetadata.BlockID = block.ID
		if err := tx.Where(&pluginDb.UnixFSNode{BlockID: block.ID}).FirstOrCreate(unixFSMetadata).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to upsert UnixFS metadata: %w", err))
			return tx
		}

		return tx
	})
}

func (s *MetadataStoreDefault) GetUnixFSMetadata(c cid.Cid) (*pluginDb.UnixFSNode, error) {
	c = encoding.NormalizeCid(c)

	var metadata pluginDb.UnixFSNode
	if err := db.RetryableTransaction(s.ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		return tx.Joins("JOIN ipfs_blocks ON ipfs_unixfs_nodes.block_id = ipfs_blocks.id").
			Where("ipfs_blocks.cid = ?", c.Bytes()).
			First(&metadata)
	}); err != nil {
		return nil, fmt.Errorf("failed to query UnixFS metadata: %w", err)
	}

	return &metadata, nil
}

func (s *MetadataStoreDefault) MarkBlockReady(c cid.Cid, ready bool) error {
	c = encoding.NormalizeCid(c)

	return db.RetryableTransaction(s.ctx, s.db, func(tx *gorm.DB) *gorm.DB {
		var block pluginDb.IPFSBlock
		if err := tx.Where("cid = ?", c.Bytes()).First(&block).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to find block: %w", err))
			return tx
		}

		if err := tx.Model(&block).Update("ready", ready).Error; err != nil {
			_ = tx.AddError(fmt.Errorf("failed to mark readyness: %w", err))
			return tx
		}

		return tx
	})
}

// NewMetadataStore creates a new blockstore backed by a renterd node
func NewMetadataStore(ctx core.Context, proto ProtoNode) *MetadataStoreDefault {
	return &MetadataStoreDefault{
		ctx:    ctx,
		proto:  proto,
		upload: core.GetService[core.UploadService](ctx, core.UPLOAD_SERVICE),
		db:     ctx.DB(),
		logger: ctx.Logger(),
	}
}

func ExtractNodeMetadata(clogger *core.Logger, block pluginCore.PinnedBlock) (*pluginDb.UnixFSNode, error) {
	logger := clogger.Named("unixfs-extraction")

	logger.Debug("Starting UnixFS node analysis", zap.Stringer("cid", block.Cid))
	analyzedNode, err := dagnode.AnalyzeNode(context.Background(), block.Node)
	if err != nil {
		logger.Debug("Failed to analyze node", zap.Stringer("cid", block.Cid), zap.Error(err))
		return nil, err
	}

	if !analyzedNode.IsUnixFS {
		logger.Debug("Node is not a UnixFS node", zap.Stringer("cid", block.Cid))
		return nil, fmt.Errorf("node is not a UnixFS node")
	}

	logger.Debug("Node is a UnixFS node", zap.Stringer("cid", block.Cid), zap.String("type", analyzedNode.UnixFSType.String()))

	metadata := &pluginDb.UnixFSNode{}

	switch analyzedNode.UnixFSType {
	case unixfs.TFile:
		metadata.Type = pluginCore.UnixFSTypeFile.ToUint8()
		logger.Debug("Processing UnixFS file", zap.Stringer("cid", block.Cid))
	case unixfs.TDirectory:
		metadata.Type = pluginCore.UnixFSTypeDirectory.ToUint8()
		logger.Debug("Processing UnixFS directory", zap.Stringer("cid", block.Cid))
	case unixfs.TSymlink:
		metadata.Type = pluginCore.UnixFSTypeSymlink.ToUint8()
		logger.Debug("Processing UnixFS symlink", zap.Stringer("cid", block.Cid))
	case unixfs.THAMTShard:
		metadata.Type = pluginCore.UnixFSTypeHAMTShard.ToUint8()
		logger.Debug("Processing UnixFS HAMT shard", zap.Stringer("cid", block.Cid))
	default:
		logger.Debug("Unsupported UnixFS type", zap.Stringer("cid", block.Cid), zap.String("type", analyzedNode.UnixFSType.String()))
		return nil, fmt.Errorf("unsupported UnixFS type: %d", analyzedNode.UnixFSType)
	}

	if analyzedNode.UnixFSType == unixfs.TFile {
		// Use FileSize as the logical UnixFS file size (local size)
		// This is the original file size before chunking, not the encoded block size
		metadata.BlockSize = int64(analyzedNode.FileSize)
		logger.Debug("File block size set from UnixFS FileSize", zap.Stringer("cid", block.Cid), zap.Int64("file_size", metadata.BlockSize))
	}

	logger.Debug("Processing child CIDs", zap.Stringer("cid", block.Cid), zap.Int("child_count", len(block.Links)))

	// Validate that all link arrays have the same length to prevent index out of bounds
	if len(analyzedNode.LinkNames) != len(analyzedNode.LinkCIDs) || len(analyzedNode.LinkSizes) != len(analyzedNode.LinkCIDs) {
		return nil, fmt.Errorf("inconsistent link array lengths: CIDs=%d, Names=%d, Sizes=%d",
			len(analyzedNode.LinkCIDs), len(analyzedNode.LinkNames), len(analyzedNode.LinkSizes))
	}

	// Convert separate arrays to format.Link structs for compatibility, filtering out invalid CIDs
	var validLinks []*format.Link
	for i, linkCIDBytes := range analyzedNode.LinkCIDs {
		linkCID, err := cid.Cast(linkCIDBytes)
		if err != nil {
			logger.Error("Failed to cast link CID, skipping", zap.Stringer("parent_cid", block.Cid), zap.Error(err))
			continue
		}
		validLinks = append(validLinks, &format.Link{
			Cid:  linkCID,
			Name: analyzedNode.LinkNames[i],
			Size: analyzedNode.LinkSizes[i],
		})
	}

	metadata.ChildCID = datatypes.NewJSONSlice(lo.Map(validLinks, func(l *format.Link, _ int) cid.Cid {
		normalized := encoding.NormalizeCid(l.Cid)
		logger.Debug("Processing child link", zap.Stringer("parent_cid", block.Cid), zap.Stringer("child_cid", normalized), zap.String("link_name", l.Name))
		return normalized
	}))

	logger.Debug("UnixFS metadata extraction completed", zap.Stringer("cid", block.Cid), zap.Any("metadata", metadata))
	return metadata, nil
}
