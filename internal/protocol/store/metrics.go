package store

import (
	"github.com/prometheus/client_golang/prometheus"

	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal/core"
)

// MetricDegradedBlocks counts serve-path verification failures that marked a
// block degraded: a lazy verify-on-serve read returned bytes that fail their
// CID, so the block leaves the verified set. Degraded blocks are never served.
const MetricDegradedBlocks = "degraded_blocks_total"

// DegradedBlocksTotal counts serve-path verification failures that degraded a
// block (one event per detection). The block is marked not-ready (BlockExists
// reports not-found) so serving is refused and quota/event billing never fires
// for it.
var DegradedBlocksTotal prometheus.Counter

func init() {
	DegradedBlocksTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: MetricDegradedBlocks,
		Help: "Total serve-path verification failures that marked a block degraded",
	})
	core.PluginMetricsRegistry(internal.ProtocolName).MustRegister(DegradedBlocksTotal)
}
