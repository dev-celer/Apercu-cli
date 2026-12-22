package grade

import (
	"testing"
	"time"

	"apercu-cli/internal/pgcontract"

	"github.com/stretchr/testify/assert"
)

func TestBoundsWorkload(t *testing.T) {
	t.Parallel()

	rows := Default().Rows
	assert.Equal(t, pgcontract.WorkloadSmall, rows.Workload(0))
	assert.Equal(t, pgcontract.WorkloadSmall, rows.Workload(99_999))
	assert.Equal(t, pgcontract.WorkloadLarge, rows.Workload(100_000))
	assert.Equal(t, pgcontract.WorkloadLarge, rows.Workload(9_999_999))
	assert.Equal(t, pgcontract.WorkloadHuge, rows.Workload(10_000_000))

	bytes := Default().Bytes
	assert.Equal(t, pgcontract.WorkloadSmall, bytes.Workload(100*MiB-1))
	assert.Equal(t, pgcontract.WorkloadLarge, bytes.Workload(100*MiB))
	assert.Equal(t, pgcontract.WorkloadHuge, bytes.Workload(10*GiB))
}

func TestRatesTraffic(t *testing.T) {
	t.Parallel()

	reads := Default().Reads
	assert.Equal(t, pgcontract.TrafficCold, reads.Traffic(0))
	assert.Equal(t, pgcontract.TrafficCold, reads.Traffic(0.99))
	assert.Equal(t, pgcontract.TrafficWarm, reads.Traffic(1))
	assert.Equal(t, pgcontract.TrafficWarm, reads.Traffic(99.9))
	assert.Equal(t, pgcontract.TrafficHot, reads.Traffic(100))
}

func TestThresholdsTraffic(t *testing.T) {
	t.Parallel()

	thresholds := Default()
	assert.Equal(t, pgcontract.TrafficCold, thresholds.Traffic(500, 500, false, false), "a lock blocking neither")
	assert.Equal(t, pgcontract.TrafficWarm, thresholds.Traffic(500, 5, false, true), "writes blocked only: the write rate")
	assert.Equal(t, pgcontract.TrafficHot, thresholds.Traffic(500, 5, true, true), "reads blocked too: the busier rate")
}

func TestThresholdsTrustsWindow(t *testing.T) {
	t.Parallel()

	thresholds := Default()
	assert.False(t, thresholds.TrustsWindow(0), "no window")
	assert.False(t, thresholds.TrustsWindow(59*60), "under an hour by default")
	assert.True(t, thresholds.TrustsWindow(60*60))

	thresholds.MinStatsWindow = 0
	assert.True(t, thresholds.TrustsWindow(1), "no minimum trusts any window")
	assert.False(t, thresholds.TrustsWindow(0), "but still needs one")

	thresholds.MinStatsWindow = 24 * time.Hour
	assert.False(t, thresholds.TrustsWindow(60*60))
}

func TestMeasureOf(t *testing.T) {
	t.Parallel()

	assert.Equal(t, MeasureNone, MeasureOf(pgcontract.OpKindMetadata))
	assert.Equal(t, MeasureNone, MeasureOf(pgcontract.OpKindConcurrent))
	assert.Equal(t, MeasureRows, MeasureOf(pgcontract.OpKindScan))
	assert.Equal(t, MeasureBytes, MeasureOf(pgcontract.OpKindRewrite))
	assert.Equal(t, MeasureUngraded, MeasureOf(pgcontract.OpKindDML))
	assert.Equal(t, MeasureUngraded, MeasureOf(pgcontract.OpKindNone), "validators mark size-independent targets with None")
}

func TestDefaults(t *testing.T) {
	t.Parallel()

	defaults := Default().Defaults
	assert.Equal(t, pgcontract.LevelMedium, pgcontract.GradeLevel(defaults.Rows, defaults.Traffic), "a scan defaults to Medium")
	assert.Equal(t, pgcontract.LevelHigh, pgcontract.GradeLevel(defaults.Bytes, defaults.Traffic), "a rewrite defaults to High")
}
