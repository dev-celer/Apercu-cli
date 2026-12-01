package metrics

import (
	"time"
)

const DefaultHotFloorReadActivity float64 = 1
const DefaultColdCeilingReadActivity float64 = 100
const DefaultHotFloorWriteActivity float64 = 1
const DefaultColdCeilingWriteActivity float64 = 100
const DefaultHotPercentile float64 = 0.75
const DefaultWarmPercentile float64 = 0.25

type LockMetrics struct {
	LockCount     int64         `yaml:"lock_count" json:"lock_count"`
	TotalDuration time.Duration `yaml:"total_duration" json:"total_duration"`
	MeanDuration  time.Duration `yaml:"mean_duration" json:"mean_duration"`
	MaxDuration   time.Duration `yaml:"max_duration" json:"max_duration"`
}
