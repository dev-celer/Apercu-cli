package engines

import (
	metricshelper "apercu-cli/helper/metrics"
	"apercu-cli/helper/warning"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/output"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSizeEngine_StoreMetricsToOutput(t *testing.T) {
	const mib, gib = grade.MiB, grade.GiB
	tests := []struct {
		name                         string
		prodSize, initial, final     int64
		wal                          int64
		wantSizeEstimate, wantWALEst *int64
		// 0 when no HIGH_WAL_VOLUME warning is expected
		wantLevel warning.Level
	}{
		{
			name:     "production ten times the preview scales both deltas",
			prodSize: 10 * gib, initial: gib, final: gib + 50*mib, wal: 200 * mib,
			wantSizeEstimate: new(500 * mib), wantWALEst: new(2000 * mib),
			// Only the scaled WAL crosses 1 GiB
			wantLevel: warning.WarningLevelLow,
		},
		{
			name:     "production smaller than the preview keeps a ratio of 1",
			prodSize: 512 * mib, initial: gib, final: gib + 10*mib, wal: 20 * mib,
			wantSizeEstimate: new(10 * mib), wantWALEst: new(20 * mib),
		},
		{
			name:     "unknown production size gives no estimate",
			prodSize: 0, initial: gib, final: gib + 10*mib, wal: 2 * gib,
			// Graded on the preview's WAL, absolute thresholds only
			wantLevel: warning.WarningLevelLow,
		},
		{
			name:     "empty preview gives no estimate",
			prodSize: 10 * gib, initial: 0, final: 10 * mib, wal: 3 * gib,
			// Graded on the preview's WAL against production size
			wantLevel: warning.WarningLevelMedium,
		},
		{
			name:     "shrinking database gives a negative estimate",
			prodSize: 4 * gib, initial: gib, final: gib - 100*mib, wal: 10 * mib,
			wantSizeEstimate: new(-400 * mib), wantWALEst: new(40 * mib),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := warning.NewWarningStore()
			e := &SizeEngine{
				prodMetrics:  metricshelper.DatabaseMetrics{DatabaseSize: tt.prodSize},
				initialSize:  tt.initial,
				finalSize:    tt.final,
				finalWAL:     tt.wal,
				warningStore: store,
			}
			m := output.NewOutputDatabaseMetrics()

			require.NoError(t, e.StoreMetricsToOutput(m))

			assert.Equal(t, output.OutputDatabaseStorageMetrics{
				InitialSize:            tt.initial,
				FinalSize:              tt.final,
				WALDelta:               tt.wal,
				EstimatedProdSizeDelta: tt.wantSizeEstimate,
				EstimatedProdWALDelta:  tt.wantWALEst,
			}, m.Storage)

			ws := store.GetWarnings()
			if tt.wantLevel == 0 {
				assert.Empty(t, ws)
				return
			}
			require.Len(t, ws, 1)
			assert.Equal(t, warning.CodeHighWALVolume, ws[0].GetCode())
			assert.Equal(t, tt.wantLevel, ws[0].GetLevel())
		})
	}
}
