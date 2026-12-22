package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"apercu-cli/helper"
	"apercu-cli/internal/pgclassify/grade"
	"apercu-cli/internal/pgcontract"
)

// DatabaseGrading overrides the thresholds finding levels are graded on. Anything omitted keeps its default.
type DatabaseGrading struct {
	Workload  GradingWorkload               `yaml:"workload,omitempty"`
	Traffic   GradingTraffic                `yaml:"traffic,omitempty"`
	Relations map[string]GradingRelationPin `yaml:"relations,omitempty"`
	Defaults  GradingDefaults               `yaml:"defaults,omitempty"`
}

// GradingWorkload is the bounds of the Small and Large workloads.
type GradingWorkload struct {
	// Rows grades the operations scanning the table, on its live tuples.
	Rows GradingBounds[int64] `yaml:"rows,omitempty"`
	// Bytes grades the operations rewriting the table, on its total size: heap, indexes and TOAST.
	Bytes GradingBounds[ByteSize] `yaml:"bytes,omitempty"`
}

// GradingBounds is the value below which a workload is Small, and below which it is Large.
type GradingBounds[T int64 | ByteSize] struct {
	Small *T `yaml:"small,omitempty"`
	Large *T `yaml:"large,omitempty"`
}

// GradingTraffic is the rates, in operations per second over the production statistics window, of the Warm and Hot traffics.
type GradingTraffic struct {
	ReadsPerSecond  GradingRates `yaml:"reads_per_second,omitempty"`
	WritesPerSecond GradingRates `yaml:"writes_per_second,omitempty"`
	// MinWindow is the shortest statistics window the rates are graded on, a Go duration: 30m, 1h, 24h.
	MinWindow *time.Duration `yaml:"min_window,omitempty"`
}

// GradingRates is the rate from which a traffic is Warm, and from which it is Hot.
type GradingRates struct {
	Warm *float64 `yaml:"warm,omitempty"`
	Hot  *float64 `yaml:"hot,omitempty"`
}

// GradingRelationPin forces the data points of a relation regardless of production statistics.
type GradingRelationPin struct {
	Workload *pgcontract.Workload `yaml:"workload,omitempty"`
	Traffic  *pgcontract.Traffic  `yaml:"traffic,omitempty"`
}

// GradingDefaults is the data points a relation is graded on when production lacks them.
type GradingDefaults struct {
	// Rows is the workload of the operations scanning the table.
	Rows *pgcontract.Workload `yaml:"rows,omitempty"`
	// Bytes is the workload of the operations rewriting the table.
	Bytes *pgcontract.Workload `yaml:"bytes,omitempty"`
	// Traffic is the traffic of the table.
	Traffic *pgcontract.Traffic `yaml:"traffic,omitempty"`
}

// Thresholds is the configured thresholds over the defaults. A nil grading is the defaults.
func (g *DatabaseGrading) Thresholds() (grade.Thresholds, error) {
	thresholds := grade.Default()
	if g == nil {
		return thresholds, nil
	}

	thresholds.Rows = mergeBounds(thresholds.Rows, g.Workload.Rows)
	thresholds.Bytes = mergeBounds(thresholds.Bytes, g.Workload.Bytes)
	thresholds.Reads = mergeRates(thresholds.Reads, g.Traffic.ReadsPerSecond)
	thresholds.Writes = mergeRates(thresholds.Writes, g.Traffic.WritesPerSecond)
	if g.Traffic.MinWindow != nil {
		thresholds.MinStatsWindow = *g.Traffic.MinWindow
	}
	thresholds.Defaults = mergeDefaults(thresholds.Defaults, g.Defaults)

	for setting, bounds := range map[string]grade.Bounds{"workload.rows": thresholds.Rows, "workload.bytes": thresholds.Bytes} {
		if bounds.Small <= 0 || bounds.Small >= bounds.Large {
			return grade.Thresholds{}, fmt.Errorf("Failed to read grading %s: small (%d) must be positive and below large (%d)", setting, bounds.Small, bounds.Large)
		}
	}
	for setting, rates := range map[string]grade.Rates{"traffic.reads_per_second": thresholds.Reads, "traffic.writes_per_second": thresholds.Writes} {
		if rates.Warm <= 0 || rates.Warm >= rates.Hot {
			return grade.Thresholds{}, fmt.Errorf("Failed to read grading %s: warm (%g) must be positive and below hot (%g)", setting, rates.Warm, rates.Hot)
		}
	}
	if thresholds.MinStatsWindow < 0 {
		return grade.Thresholds{}, fmt.Errorf("Failed to read grading traffic.min_window: %s must not be negative", thresholds.MinStatsWindow)
	}

	for name, pin := range g.Relations {
		schema, table, qualified := strings.Cut(name, ".")
		if !qualified || schema == "" || table == "" {
			return grade.Thresholds{}, fmt.Errorf("Failed to read grading relations: %q must be qualified as schema.table", name)
		}
		thresholds.Relations[helper.FullRelationName{Schema: schema, Table: table}] = grade.Pin{Workload: pin.Workload, Traffic: pin.Traffic}
	}
	return thresholds, nil
}

func mergeBounds[T int64 | ByteSize](bounds grade.Bounds, configured GradingBounds[T]) grade.Bounds {
	if configured.Small != nil {
		bounds.Small = int64(*configured.Small)
	}
	if configured.Large != nil {
		bounds.Large = int64(*configured.Large)
	}
	return bounds
}

func mergeRates(rates grade.Rates, configured GradingRates) grade.Rates {
	if configured.Warm != nil {
		rates.Warm = *configured.Warm
	}
	if configured.Hot != nil {
		rates.Hot = *configured.Hot
	}
	return rates
}

func mergeDefaults(defaults grade.Defaults, configured GradingDefaults) grade.Defaults {
	if configured.Rows != nil {
		defaults.Rows = *configured.Rows
	}
	if configured.Bytes != nil {
		defaults.Bytes = *configured.Bytes
	}
	if configured.Traffic != nil {
		defaults.Traffic = *configured.Traffic
	}
	return defaults
}

// ByteSize is a size in bytes, written as plain bytes or with an IEC unit: 512KiB, 100MiB, 10GiB, 1TiB.
type ByteSize int64

var byteUnits = []struct {
	suffix string
	factor int64
}{
	{"KiB", grade.KiB},
	{"MiB", grade.MiB},
	{"GiB", grade.GiB},
	{"TiB", grade.TiB},
	{"B", 1},
}

// ParseByteSize reads a size in bytes, with or without an IEC unit.
func ParseByteSize(s string) (ByteSize, error) {
	value := strings.TrimSpace(s)
	factor := int64(1)
	for _, unit := range byteUnits {
		if number, found := strings.CutSuffix(value, unit.suffix); found {
			value, factor = strings.TrimSpace(number), unit.factor
			break
		}
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil || number < 0 {
		return 0, fmt.Errorf("Failed to read size %q: expected bytes, or a number with a KiB, MiB, GiB or TiB unit", s)
	}
	return ByteSize(number * factor), nil
}

func (b *ByteSize) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	parsed, err := ParseByteSize(s)
	if err != nil {
		return err
	}
	*b = parsed
	return nil
}
