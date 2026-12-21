package metrics

import "apercu-cli/helper"

type TableMetrics struct {
	RowCount int64 `json:"row_count"`
	// TableSize in bytes
	TableSize       int64    `json:"table_size"`
	WritesPerSecond *float64 `json:"writes_per_second,omitempty"`
	ScanPerSecond   *float64 `json:"scans_per_second,omitempty"`
}

type DatabaseMetrics struct {
	// DatabaseSize in bytes
	DatabaseSize  int64   `json:"database_size" yaml:"database_size"`
	ServerVersion float32 `json:"server_version" yaml:"server_version"`
	// ServerVersionText is server_version as production reports it, which the float can't keep (16.10 reads 16.1)
	ServerVersionText string                                   `json:"-" yaml:"-"`
	TablesMetrics     map[helper.FullRelationName]TableMetrics `json:"tables_metrics" yaml:"tables_metrics"`
}
