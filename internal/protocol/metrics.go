package protocol

import (
	"github.com/prometheus/client_golang/prometheus"

	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal/core"
)

const MetricInvalidBlocks = "invalid_blocks_total"

// InvalidBlocksTotal counts blocks rejected at ingest because their bytes did
// not verify against their CID. Invalid blocks
// never enter storage, metadata, pin sets, or serving; the block queue
// collects them here and reports them with the workflow.
var InvalidBlocksTotal prometheus.Counter

func init() {
	InvalidBlocksTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: MetricInvalidBlocks,
		Help: "Total number of blocks rejected at ingest for failing CID verification",
	})
	core.PluginMetricsRegistry(internal.ProtocolName).MustRegister(InvalidBlocksTotal)
}
