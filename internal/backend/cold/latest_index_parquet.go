// latest_index_parquet.go validates and caches the latest index for one archive snapshot.
package cold

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	_ "github.com/duckdb/duckdb-go/v2"
)

// latestIndexCache coalesces reads for the currently requested snapshot. Short
// negative caching lets a missing or transiently unavailable index be retried.
type latestIndexCache struct {
	fetch func(context.Context, string) ([]byte, error)

	mu       sync.Mutex
	metadata string
	index    *coldDayIndex
	retryAt  time.Time
}

// candidates keeps the snapshot's table alive while DuckDB reads it.
func (cache *latestIndexCache) candidates(ctx context.Context, metadata string, filters map[string]string, start, end time.Time) ([]time.Time, bool) {
	if cache == nil || metadata == "" || ctx.Err() != nil {
		return nil, false
	}
	args, supported := parseLatestIndexFilters(filters)
	if !supported {
		return nil, false
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.fetch == nil {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	index := cache.load(ctx, metadata)
	days, eligible, err := index.candidates(ctx, metadata, args, start, end)
	if err != nil {
		log.Printf("managed latest index lookup: %v", err)
		return nil, false
	}
	return days, eligible
}

// close releases the cached in-memory DuckDB database.
func (cache *latestIndexCache) close() error {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	cache.fetch = nil
	if cache.index == nil {
		return nil
	}
	err := cache.index.db.Close()
	cache.index = nil
	return err
}

// load is called with cache.mu held.
func (cache *latestIndexCache) load(ctx context.Context, metadata string) *coldDayIndex {
	if cache.metadata == metadata && (cache.index != nil || time.Now().Before(cache.retryAt)) {
		return cache.index
	}
	if ctx.Err() != nil {
		return nil
	}
	raw, err := cache.fetch(ctx, metadata)
	var index *coldDayIndex
	if err == nil && raw != nil {
		index, err = decodeLatestParquet(ctx, raw, metadata)
	}
	if ctx.Err() != nil {
		if index != nil {
			index.db.Close()
		}
		return nil
	}
	if err != nil {
		log.Printf("managed latest index: %v", err)
	}
	if cache.index != nil {
		cache.index.db.Close()
	}
	cache.metadata, cache.index, cache.retryAt = metadata, index, time.Now().Add(30*time.Second)
	return index
}

// decodeLatestParquet verifies the snapshot identity, coverage, and key/day layout.
func decodeLatestParquet(ctx context.Context, raw []byte, metadata string) (*coldDayIndex, error) {
	reader, err := file.NewParquetReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	header := reader.MetaData().KeyValueMetadata()
	version, pinned := header.FindValue("sage_index_version"), header.FindValue("sage_iceberg_metadata")
	startDate, endDate := header.FindValue("sage_coverage_start"), header.FindValue("sage_coverage_end")
	if version == nil || *version != "1" || pinned == nil || *pinned != metadata || startDate == nil || endDate == nil {
		return nil, fmt.Errorf("invalid Parquet latest index snapshot header")
	}
	start, startErr := time.Parse(time.DateOnly, *startDate)
	end, endErr := time.Parse(time.DateOnly, *endDate)
	if startErr != nil || endErr != nil || !end.After(start) {
		return nil, fmt.Errorf("invalid Parquet latest index coverage")
	}
	dir, err := os.MkdirTemp("", "beehive-latest-index-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "index.parquet")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		return nil, err
	}
	db, err := sql.Open("duckdb", "?threads=1&memory_limit=256MB")
	if err != nil {
		return nil, err
	}
	ready := false
	defer func() {
		if !ready {
			db.Close()
		}
	}()
	db.SetMaxOpenConns(1)
	rows, err := db.QueryContext(ctx, "SELECT * FROM read_parquet(?, hive_partitioning=false) LIMIT 0", path)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	names := []string{"vsn", "name", "sensor", "plugin", "days"}
	types := []string{"VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "DATE[]"}
	if len(columns) != len(names) {
		return nil, fmt.Errorf("unexpected Parquet latest index columns")
	}
	for i, column := range columns {
		if column.Name() != names[i] || column.DatabaseTypeName() != types[i] {
			return nil, fmt.Errorf("invalid Parquet latest index column %s", column.Name())
		}
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, "CREATE TABLE latest_index AS SELECT vsn, name, sensor, plugin, days FROM read_parquet(?, hive_partitioning=false)", path)
	if err != nil {
		return nil, err
	}

	var count, invalid int64
	err = db.QueryRowContext(ctx, `
SELECT count(*), count(*) FILTER (WHERE days IS NULL OR len(days) = 0
    OR list_count(days) <> len(days) OR list_min(days) < ?::DATE OR list_max(days) >= ?::DATE)
FROM latest_index`, *startDate, *endDate).Scan(&count, &invalid)
	if err != nil {
		return nil, err
	}
	if invalid != 0 || count != reader.NumRows() {
		return nil, fmt.Errorf("invalid or incomplete Parquet latest index days")
	}
	ready = true
	return &coldDayIndex{metadata: metadata, start: start, end: end, db: db}, nil
}
