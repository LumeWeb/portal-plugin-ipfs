package protocol

import (
	"context"

	"github.com/ipfs/go-cid"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal/core"
	"go.uber.org/zap"
)

// ConvergePinnedBlocks registers locally-stored blocks into the pinning user's
// shared space so membership converges for objects pinned before a renter_spaces
// row existed. It is best-effort and non-fatal: probe misses, import failures,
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

	for _, c := range cids {
		hash := internal.NewIPFSHash(c)
		// objectKey must match renter_objects.object_key: the B58 multihash.
		objectKey := []byte(proto.EncodeFileName(hash))

		exists, err := renter.SpaceObjectExists(ctx, userID, internal.ProtocolName, objectKey)
		if err != nil {
			// Infrastructure failure: membership is unknown, so skip rather
			// than import (treat as unknown, not absent).
			coreCtx.Logger().Warn("space probe failed; skipping convergence for block",
				zap.Stringer("cid", c), zap.Error(err))
			continue
		}
		if exists {
			continue
		}

		// ImportObject is idempotent, so a racing probe miss simply re-imports without duplicating membership or quota.
		if err := storageSvc.ImportObject(ctx, userID, proto, hash); err != nil {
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
