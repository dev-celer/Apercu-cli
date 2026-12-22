package config

import (
	"testing"
	"time"

	"apercu-cli/helper"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestGradingThresholds(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig("testdata")
	require.NoError(t, err)

	thresholds, err := cfg.Databases["mydb"].Grading.Thresholds()
	require.NoError(t, err)

	defaults := grade.Default()
	assert.Equal(t, grade.Bounds{Small: 50_000, Large: defaults.Rows.Large}, thresholds.Rows, "an omitted bound keeps its default")
	assert.Equal(t, grade.Bounds{Small: 512 * grade.MiB, Large: 20 * grade.GiB}, thresholds.Bytes)
	assert.Equal(t, defaults.Reads, thresholds.Reads)
	assert.Equal(t, grade.Rates{Warm: 0.5, Hot: 50}, thresholds.Writes)
	assert.Equal(t, 30*time.Minute, thresholds.MinStatsWindow)

	hot, cold, small := pgcontract.TrafficHot, pgcontract.TrafficCold, pgcontract.WorkloadSmall
	assert.Equal(t, map[helper.FullRelationName]grade.Pin{
		{Schema: "public", Table: "events"}:  {Traffic: &hot},
		{Schema: "public", Table: "archive"}: {Traffic: &cold, Workload: &small},
	}, thresholds.Relations)
	assert.Equal(t, grade.Defaults{Rows: pgcontract.WorkloadHuge, Bytes: defaults.Defaults.Bytes, Traffic: pgcontract.TrafficHot}, thresholds.Defaults,
		"an omitted default keeps its built-in value")
}

func TestGradingThresholds_Defaults(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig("testdata/minimal")
	require.NoError(t, err)

	thresholds, err := cfg.Databases["mydb"].Grading.Thresholds()
	require.NoError(t, err)
	assert.Equal(t, grade.Default(), thresholds)
}

func TestGradingThresholds_Invalid(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"small above large":   "workload: { rows: { small: 20000000 } }",
		"zero small":          "workload: { bytes: { small: 0 } }",
		"warm above hot":      "traffic: { reads_per_second: { warm: 200 } }",
		"negative min window": "traffic: { min_window: -1h }",
		"unitless min window": "traffic: { min_window: 3600 }",
		"unqualified pin":     "relations: { events: { traffic: hot } }",
		"unknown traffic pin": "relations: { public.events: { traffic: lukewarm } }",
		"unknown size unit":   "workload: { bytes: { small: 10GB } }",
		"unknown default":     "defaults: { traffic: lukewarm }",
	}
	for name, source := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// Spellings are rejected while the file is read, bounds and names once the thresholds are built.
			var grading DatabaseGrading
			if err := yaml.Unmarshal([]byte(source), &grading); err != nil {
				return
			}
			_, err := grading.Thresholds()
			assert.Error(t, err)
		})
	}
}

func TestParseByteSize(t *testing.T) {
	t.Parallel()

	for input, expected := range map[string]ByteSize{
		"1024":   1024,
		"512B":   512,
		"16KiB":  ByteSize(16 * grade.KiB),
		"100MiB": ByteSize(100 * grade.MiB),
		"10 GiB": ByteSize(10 * grade.GiB),
		"2TiB":   ByteSize(2 * grade.TiB),
	} {
		size, err := ParseByteSize(input)
		require.NoError(t, err, input)
		assert.Equal(t, expected, size, input)
	}

	for _, input := range []string{"", "ten", "-1", "1.5GiB", "10GB"} {
		_, err := ParseByteSize(input)
		assert.Error(t, err, input)
	}

	var bounds GradingBounds[ByteSize]
	require.NoError(t, yaml.Unmarshal([]byte("{ small: 1048576, large: 1GiB }"), &bounds))
	assert.Equal(t, ByteSize(grade.MiB), *bounds.Small, "a plain YAML integer is bytes")
	assert.Equal(t, ByteSize(grade.GiB), *bounds.Large)
}
