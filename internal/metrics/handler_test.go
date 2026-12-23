package metrics

import (
	"testing"

	"apercu-cli/config"
	"apercu-cli/helper/warning"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An unreachable production doesn't stop the run: the handler goes on without it and reports why.
func TestNewMetricsHandler_ProductionUnreachable(t *testing.T) {
	t.Parallel()

	// Nothing listens on port 1, so the connection is refused at once
	const unreachable = "postgres://apercu:apercu@127.0.0.1:1/prod?sslmode=disable&connect_timeout=5"
	store := warning.NewWarningStore()
	h, err := NewMetricsHandler(unreachable, "postgres://apercu:apercu@127.0.0.1:1/preview?sslmode=disable", &config.Database{}, store)
	require.NoError(t, err)
	defer h.Close()

	production := h.GetProduction()
	assert.False(t, production.StatsRead)
	assert.Empty(t, production.ServerVersion)
	assert.Contains(t, production.Error, "connection refused")
	assert.Nil(t, h.prodDb, "nothing else waits on production")
	assert.Empty(t, h.output.Prod.TablesMetrics)
	assert.Empty(t, store.GetWarnings(), "the report says production was unreachable, no warning needed")
}
