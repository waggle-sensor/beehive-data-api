package cold

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	model "beehive-data-api/internal/query"
)

func testLatestParquet(t *testing.T) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	source := `SELECT 'W067' AS vsn, 'env.temperature' AS name, 'es642' AS sensor, plugin, days
		FROM (VALUES ('app1', [DATE '2024-05-07']),
		('app2', [DATE '2024-05-07', DATE '2024-05-05'])) AS apps(plugin, days)
		UNION ALL SELECT 'W067', 'env.humidity', 'es642', 'app1', [DATE '2024-05-08']
		UNION ALL SELECT 'W067', 'env.humidity', NULL, 'app1', [DATE '2024-05-09']
		UNION ALL SELECT NULL, 'env.humidity', 'es642', NULL, [DATE '2024-05-10']`
	_, err = db.Exec(`COPY (` + source + `) TO '` + path + `'
		(FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {sage_index_version:'1',
		sage_iceberg_metadata:'` + indexTestMetadata + `',sage_coverage_start:'2024-04-01',sage_coverage_end:'2024-05-31'})`)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestParquetLatestIndexSnapshotAndCache(t *testing.T) {
	ctx := context.Background()
	raw := testLatestParquet(t)
	if _, err := decodeLatestParquet(ctx, raw, indexTestMetadata+".different"); err == nil {
		t.Fatal("accepted an index for a different snapshot")
	}
	calls := 0
	backend := &Backend{latestIndex: latestIndexCache{fetch: func(_ context.Context, metadata string) ([]byte, error) {
		calls++
		if metadata != indexTestMetadata {
			return nil, nil
		}
		return raw, nil
	}}}
	t.Cleanup(func() { backend.Close() })
	key := map[string]string{"vsn": "W067", "name": "env.temperature", "sensor": "es642"}
	for range 2 {
		days, ok := backend.LatestCandidateDays(model.WithColdMetadata(ctx, indexTestMetadata), key,
			mustIndexTime(t, "2024-04-01T00:00:00Z"), mustIndexTime(t, "2024-05-31T00:00:00Z"))
		if !ok || len(days) != 2 {
			t.Fatalf("expected two dates from the Parquet index, got %v", days)
		}
	}
	for range 2 {
		if _, ok := backend.LatestCandidateDays(model.WithColdMetadata(ctx, indexTestMetadata+".different"), key,
			mustIndexTime(t, "2024-04-01T00:00:00Z"), mustIndexTime(t, "2024-05-31T00:00:00Z")); ok {
			t.Fatal("used the old index for a new snapshot")
		}
	}
	if calls != 2 {
		t.Fatalf("snapshot loads = %d, want 2", calls)
	}
}
