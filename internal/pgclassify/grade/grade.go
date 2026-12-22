// Package grade holds the thresholds a finding level is graded on from production workload and traffic.
package grade

import (
	"time"

	"apercu-cli/helper"
	"apercu-cli/internal/pgcontract"
)

const (
	KiB int64 = 1 << 10
	MiB int64 = 1 << 20
	GiB int64 = 1 << 30
	TiB int64 = 1 << 40
)

// Bounds split a measured value into workloads: Small below Small, Large below Large, Huge above.
type Bounds struct {
	Small int64
	Large int64
}

// Workload is the workload of a measured value.
func (b Bounds) Workload(value int64) pgcontract.Workload {
	switch {
	case value < b.Small:
		return pgcontract.WorkloadSmall
	case value < b.Large:
		return pgcontract.WorkloadLarge
	default:
		return pgcontract.WorkloadHuge
	}
}

// Rates split an activity rate into traffics: Cold below Warm, Warm below Hot, Hot above.
type Rates struct {
	Warm float64
	Hot  float64
}

// Traffic is the traffic of an activity rate, in operations per second.
func (r Rates) Traffic(perSecond float64) pgcontract.Traffic {
	switch {
	case perSecond >= r.Hot:
		return pgcontract.TrafficHot
	case perSecond >= r.Warm:
		return pgcontract.TrafficWarm
	default:
		return pgcontract.TrafficCold
	}
}

// Pin forces a relation data point regardless of production statistics. nil keeps the measured one, or the default.
type Pin struct {
	Workload *pgcontract.Workload
	Traffic  *pgcontract.Traffic
}

// Defaults are the data points a relation is graded on when production lacks them: production unreachable, the
// relation unknown to it, or its statistics unusable.
type Defaults struct {
	// Rows is the workload of an operation scanning the relation.
	Rows pgcontract.Workload
	// Bytes is the workload of an operation rewriting the relation.
	Bytes pgcontract.Workload
	// Traffic is the traffic of the relation, whatever activity the lock blocks.
	Traffic pgcontract.Traffic
}

// Thresholds are the bounds the level grading is done with.
type Thresholds struct {
	// Rows grades scan workloads on the live tuples.
	Rows Bounds
	// Bytes grades rewrite workloads on the total relation size: heap, indexes and TOAST.
	Bytes Bounds
	// Reads grades the sequential and index scans per second, counted when the lock blocks reads.
	Reads Rates
	// Writes grades the inserted, updated and deleted tuples per second, counted when the lock blocks writes.
	Writes Rates
	// MinStatsWindow is the shortest production statistics window the rates are trusted over. A restart, a scale to
	// zero or a stats reset starts the window over, and a few minutes of activity don't say how busy a relation is.
	MinStatsWindow time.Duration
	// Relations pins data points per relation.
	Relations map[helper.FullRelationName]Pin
	// Defaults stand in for the data points production lacks.
	Defaults Defaults
}

// Default is the thresholds used when nothing is configured.
func Default() Thresholds {
	return Thresholds{
		Rows:           Bounds{Small: 100_000, Large: 10_000_000},
		Bytes:          Bounds{Small: 100 * MiB, Large: 10 * GiB},
		Reads:          Rates{Warm: 1, Hot: 100},
		Writes:         Rates{Warm: 1, Hot: 100},
		MinStatsWindow: time.Hour,
		Relations:      map[helper.FullRelationName]Pin{},
		Defaults:       Defaults{Rows: pgcontract.WorkloadLarge, Bytes: pgcontract.WorkloadHuge, Traffic: pgcontract.TrafficWarm},
	}
}

// Traffic is how busy a relation is for the activity a lock blocks: the busiest of its read and write rates among those
// blocked, cold when neither is.
func (t Thresholds) Traffic(readsPerSecond, writesPerSecond float64, readBlocking, writeBlocking bool) pgcontract.Traffic {
	traffic := pgcontract.TrafficCold
	if readBlocking {
		traffic = pgcontract.MaxTraffic(traffic, t.Reads.Traffic(readsPerSecond))
	}
	if writeBlocking {
		traffic = pgcontract.MaxTraffic(traffic, t.Writes.Traffic(writesPerSecond))
	}
	return traffic
}

// TrustsWindow reports whether rates averaged over a statistics window of that many seconds can be graded on.
func (t Thresholds) TrustsWindow(seconds float64) bool {
	return seconds > 0 && seconds >= t.MinStatsWindow.Seconds()
}

// Pin is the pinned data points of a relation.
func (t Thresholds) Pin(name helper.FullRelationName) Pin {
	return t.Relations[name]
}

// Measure is what an operation kind is graded on.
type Measure uint8

const (
	// MeasureNone is an operation whose workload is None whatever the relation size.
	MeasureNone Measure = iota
	// MeasureRows is an operation that scales with the relation live tuples.
	MeasureRows
	// MeasureBytes is an operation that scales with the total relation size.
	MeasureBytes
	// MeasureUngraded is an operation the grading does not cover.
	MeasureUngraded
)

// MeasureOf is what an operation kind workload is measured on.
//
// OpKindNone is not graded: validators use it on targets whose risk does not depend on the relation size.
func MeasureOf(op pgcontract.OpKind) Measure {
	switch op {
	case pgcontract.OpKindMetadata, pgcontract.OpKindConcurrent:
		return MeasureNone
	case pgcontract.OpKindScan:
		return MeasureRows
	case pgcontract.OpKindRewrite:
		return MeasureBytes
	default:
		return MeasureUngraded
	}
}
