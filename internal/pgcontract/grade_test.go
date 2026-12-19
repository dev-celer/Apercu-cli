package pgcontract

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGradeLevel(t *testing.T) {
	t.Parallel()

	// The spec matrix, LevelUnset being information.
	expected := map[Workload][3]Level{
		WorkloadNone:  {LevelUnset, LevelUnset, LevelUnset},
		WorkloadSmall: {LevelUnset, LevelLow, LevelMedium},
		WorkloadLarge: {LevelLow, LevelMedium, LevelHigh},
		WorkloadHuge:  {LevelMedium, LevelHigh, LevelHigh},
	}
	for workload, levels := range expected {
		for traffic, level := range levels {
			assert.Equal(t, level, GradeLevel(workload, Traffic(traffic)), "%s x %s", workload, Traffic(traffic))
		}
	}
}

func TestWorkloadAndTraffic(t *testing.T) {
	t.Parallel()

	for _, spelling := range []string{"huge", "HUGE", "Huge"} {
		workload, err := ParseWorkload(spelling)
		require.NoError(t, err)
		assert.Equal(t, WorkloadHuge, workload)
	}
	for workload := range workloadNames {
		text, err := workload.MarshalText()
		require.NoError(t, err)
		var parsed Workload
		require.NoError(t, parsed.UnmarshalText(text))
		assert.Equal(t, workload, parsed)
	}
	_, err := ParseWorkload("tiny")
	assert.Error(t, err)

	for traffic := range trafficNames {
		text, err := traffic.MarshalText()
		require.NoError(t, err)
		var parsed Traffic
		require.NoError(t, parsed.UnmarshalText(text))
		assert.Equal(t, traffic, parsed)
	}
	_, err = ParseTraffic("lukewarm")
	assert.Error(t, err)

	assert.Equal(t, TrafficHot, MaxTraffic(TrafficWarm, TrafficHot, TrafficCold))
	assert.Equal(t, TrafficCold, MaxTraffic())
}

func TestGradingSource(t *testing.T) {
	t.Parallel()

	for source := range gradingSourceNames {
		text, err := source.MarshalText()
		require.NoError(t, err)
		var parsed GradingSource
		require.NoError(t, parsed.UnmarshalText(text))
		assert.Equal(t, source, parsed)
	}
	parsed, err := ParseGradingSource("")
	require.NoError(t, err)
	assert.Equal(t, GradingSourceUnset, parsed)
	_, err = ParseGradingSource("guess")
	assert.Error(t, err)

	// A pin outweighs a default, a default outweighs production.
	assert.Equal(t, GradingSourcePin, max(GradingSourceProd, GradingSourcePin, GradingSourceDefault))
	assert.Equal(t, GradingSourceDefault, max(GradingSourceProd, GradingSourceDefault))
}
