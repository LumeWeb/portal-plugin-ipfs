package protocol

import (
	"context"

	"github.com/ipfs/go-cid"
	"github.com/samber/lo"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal/core"
	"go.uber.org/zap"
)

// ConvergePinnedBlocks registers locally-stored blocks into the pinning user's
// shared space so membership converges for objects pinned before a renter_spaces
// row existed. It is best-effort and non-fatal: a failed batch probe, import failures,
// and missing services are logged and skipped, never failing the pin. Exported
// for direct testing under internal/protocol/tests.
func ConvergePinnedBlocks(ctx context.Context, proto core.StorageProtocol, userID uint, cids []cid.Cid) error {
	// Service resolution needs a core.Context. Execute's ctx is tracing-wrapped,
	// so callers wire in h.Context(); anything else is skipped, not guessed at.
	coreCtx, ok := ctx.(core.Context)
	if !ok {
		zap.L().Warn("space convergence skipped: context has no service registry")
		return nil
	}

	// Optional lookups keep a missing service non-fatal to the pin.
	renter := core.GetServiceOptional[core.RenterService](coreCtx, core.RENTER_SERVICE)
	if renter == nil {
		coreCtx.Logger().Warn("renter service unavailable; skipping space convergence")
		return nil
	}
	storageSvc := core.GetServiceOptional[core.StorageService](coreCtx, core.STORAGE_SERVICE)
	if storageSvc == nil {
		coreCtx.Logger().Warn("storage service unavailable; skipping space convergence")
		return nil
	}

	hashes := lo.Map(cids, func(c cid.Cid, _ int) core.StorageHash {
		return internal.NewIPFSHash(c)
	})
	// objectKey must match renter_objects.object_key: the B58 multihash.
	objectKeys := lo.Map(hashes, func(h core.StorageHash, _ int) []byte {
		return []byte(proto.EncodeFileName(h))
	})

	exists, err := renter.ObjectsExistInSpace(ctx, userID, internal.ProtocolName, objectKeys)
	if err != nil {
		// Wholesale probe failure: membership is unknown for every block, so
		// converge nothing rather than guess (unknown, not absent).
		coreCtx.Logger().Warn("space batch probe failed; skipping convergence",
			zap.Int("count", len(cids)), zap.Error(err))
		return nil
	}

	if len(exists) != len(objectKeys) {
		// Verdicts must parallel objectKeys; a mismatch is as unknown as an
		// error, so skip rather than index out of range or guess.
		coreCtx.Logger().Warn("space batch probe verdict count mismatch; skipping convergence",
			zap.Int("expected", len(objectKeys)), zap.Int("got", len(exists)))
		return nil
	}

	for i, c := range cids {
		if exists[i] {
			continue
		}
		// ImportObject is idempotent, so a per-key miss — including a lookup
		// error the batch collapses to absent — re-imports without duplicating
		// membership or quota.
		if err := storageSvc.ImportObject(ctx, userID, proto, hashes[i]); err != nil {
			if core.IsRenterErrorType(err, core.ErrKeyRenterObjectNotImportable) {
				coreCtx.Logger().Debug("block not importable into space; skipping",
					zap.Stringer("cid", c))
				continue
			}
			coreCtx.Logger().Warn("convergence import failed",
				zap.Stringer("cid", c), zap.Error(err))
			continue
		}
	}

	return nil
}
