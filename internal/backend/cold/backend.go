// backend.go reads one Iceberg snapshot through DuckDB. The metadata URL is
// the pinned snapshot when the coordinator set one, otherwise the lakehouse hint.

package cold

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"

	"beehive-data-api/internal/arrowio"
	model "beehive-data-api/internal/query"
	"beehive-data-api/internal/query/aggregate"
)

// Backend reads the Iceberg cold tier with DuckDB.
//
// DuckDB's iceberg extension scans a metadata URL over HTTPS, using a
// bearer token for Pelican. A newline-JSON response scans rows through
// database/sql. An Arrow response reads DuckDB record batches directly
// (cold_arrow.go) so those rows are not copied into Go records. The token
// is installed as an http secret, which is database-global, so queries run
// one at a time.
type Backend struct {
	Table model.TableIdentity
	coldArrowState
	DB            *sql.DB
	connector     *duckdb.Connector
	Lakehouse     string
	KeyPath       string
	Client        *http.Client
	ProfileDir    string
	IOSettings    *IOSettings
	SourceBucket  string // configured hot bucket; a query override must match it
	encodingMu    sync.Mutex
	encodingURL   string // last snapshot whose value encoding was read
	encodingValue string // sage.value.encoding for encodingURL; empty means no uint restoration
	latestIndex   latestIndexCache

	mu     sync.Mutex
	closed bool
}

// Close closes the cold backend.
// Waits for active cold results and releases both query engines.
func (backend *Backend) Close() error {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.closed {
		return nil
	}
	backend.closed = true
	err := errors.Join(backend.closeArrow(), backend.latestIndex.close())
	if backend.DB != nil {
		err = errors.Join(err, backend.DB.Close())
	}
	return err
}

// NewBackend opens DuckDB and loads the httpfs and iceberg extensions.
// The first call downloads those extensions; later connections only LOAD them.
func NewBackend(lakehouse, keyPath string, settings IOSettings, table model.TableIdentity) (*Backend, error) {
	lakehouse = strings.TrimRight(lakehouse, "/")
	if lakehouse == "" {
		return nil, fmt.Errorf("cold lakehouse is empty")
	}
	if _, err := readScope(lakehouse); err != nil {
		return nil, err
	}
	if _, err := loadPelicanKey(keyPath); err != nil {
		return nil, fmt.Errorf("pelican key: %w", err)
	}

	connector, err := duckdb.NewConnector("", func(execer driver.ExecerContext) error {
		ctx := context.Background()
		for _, q := range coldDuckDBSetup(&settings) {
			if _, err := execer.ExecContext(ctx, q, nil); err != nil {
				return fmt.Errorf("%s: %w", q, err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(2)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	var engineVersion string
	if err := db.QueryRow("SELECT version()").Scan(&engineVersion); err != nil {
		db.Close()
		return nil, err
	}
	if !strings.HasPrefix(engineVersion, "v2.0.") {
		db.Close()
		return nil, fmt.Errorf("expected DuckDB 2.0.x, linked %s", engineVersion)
	}
	log.Printf("cold DuckDB %s threads=2 memory_limit=3GB async_threads=%d read_ahead_depth=%d", engineVersion, settings.AsyncThreads, settings.ReadAheadDepth)
	return &Backend{
		Table:      table,
		DB:         db,
		connector:  connector,
		Lakehouse:  lakehouse,
		KeyPath:    keyPath,
		Client:     &http.Client{Timeout: 30 * time.Second},
		IOSettings: &settings,
	}, nil
}

// Query queries the cold backend.
// Reads version-hint.text, then streams the rows inside the query window.
func (backend *Backend) Query(ctx context.Context, query *model.Query) (model.Results, error) {
	if query.Latest {
		if err := backend.ValidateSourceBucket(query); err != nil {
			return nil, err
		}
	}
	return backend.query(ctx, query, false, nil)
}

// QuerySource executes a caller's SQL plan over this tier's raw observations.
// Source bounds and filters are supplied explicitly; there is no staged context.
func (backend *Backend) QuerySource(ctx context.Context, query *model.Query, restoreUnsigned bool, plan func(string, time.Time) (string, error)) (model.Results, error) {
	if query.Func != nil || query.Window != nil || query.Head != nil || query.Tail != nil {
		return nil, fmt.Errorf("source execution requires raw cold bounds and filters")
	}
	if plan == nil {
		return nil, fmt.Errorf("source SQL plan is required")
	}
	if err := backend.ValidateSourceBucket(query); err != nil {
		return nil, err
	}
	return backend.query(ctx, query, restoreUnsigned, plan)
}

// query runs one cold statement. A caller plan replaces the usual extract SQL.
// restoreUnsigned asks the snapshot whether stored uint64 decimals must be restored.
func (backend *Backend) query(ctx context.Context, query *model.Query, restoreUnsigned bool, plan func(string, time.Time) (string, error)) (model.Results, error) {
	if query.Func != nil {
		now := time.Now().UTC()
		_, end, err := aggregate.Bounds(query, now)
		if err != nil {
			return nil, err
		}
		if query.End == "" {
			resolved := *query
			resolved.End = end.Format(time.RFC3339Nano)
			query = &resolved
		}
		if err := backend.ValidateSourceBucket(query); err != nil {
			return nil, err
		}
	}

	profile := coldProfileFromContext(ctx)
	handedOff := false
	if profile == nil && arrowio.WantsResult(ctx) && backend.ProfileDir != "" {
		var profileErr error
		profile, profileErr = newColdQueryProfile(ctx, backend.ProfileDir)
		if profileErr != nil {
			log.Printf("cold profile creation: %v", profileErr)
		} else {
			ctx = context.WithValue(ctx, coldQueryProfileKey{}, profile)
		}
	}
	defer func() {
		if !handedOff {
			profile.finish(true)
		}
	}()
	phaseStart := coldProfileClock(profile)

	key, err := loadPelicanKey(backend.KeyPath)
	if err != nil {
		return nil, err
	}
	scope, err := readScope(backend.Lakehouse)
	if err != nil {
		return nil, err
	}
	// Longer than the API's cold timeout, so a query does not outlive its token.
	tok, err := mintSciToken(key, scope, time.Now(), 20*time.Minute)
	if err != nil {
		return nil, err
	}

	profile.duration("auth_seconds", phaseStart)
	phaseStart = coldProfileClock(profile)
	metadataURL := model.ColdMetadata(ctx)
	if metadataURL == "" {
		stem, err := backend.readHint(ctx, tok)
		if err != nil {
			return nil, err
		}
		metadataURL = fmt.Sprintf("%s/metadata/%s.metadata.json", backend.Table.Location(backend.Lakehouse), stem)
	} else {
		prefix := backend.Table.Location(backend.Lakehouse) + "/metadata/"
		if !strings.HasPrefix(metadataURL, prefix) || !strings.HasSuffix(metadataURL, ".metadata.json") ||
			!validHintStem(strings.TrimSuffix(strings.TrimPrefix(metadataURL, prefix), ".metadata.json")) {
			return nil, fmt.Errorf("managed metadata is outside the configured table")
		}
	}
	profile.duration("hint_http_seconds", phaseStart)
	phaseStart = coldProfileClock(profile)
	// Latest needs at most one row. The HTTP encoder can turn that row into
	// Arrow after tier routing without opening a native Arrow stream here.
	arrowResult := arrowio.WantsResult(ctx) && !query.Latest
	now := time.Now().UTC()
	var statement string
	if query.Func != nil || plan != nil {
		encoding := ""
		if query.Func != nil || restoreUnsigned {
			var e error
			encoding, e = backend.aggregateEncoding(ctx, metadataURL, tok)
			if e != nil {
				return nil, e
			}
			profile.duration("encoding_metadata_seconds", phaseStart)
			phaseStart = coldProfileClock(profile)
		}
		if plan != nil {
			var source string
			source, err = buildColdRawSource(query, metadataURL, encoding, now)
			if err == nil {
				statement, err = plan(source, now)
			}
		} else {
			statement, err = buildColdAggregateSQL(query, metadataURL, encoding, now)
		}
	} else if len(query.FilterValueFields) > 0 {
		statement, err = buildFilterValuesSQL(query, metadataURL, now)
	} else if arrowResult {
		statement, err = buildColdArrowSQL(query, metadataURL, now)
	} else {
		statement, err = buildColdSQL(query, metadataURL, now)
	}
	if err != nil {
		return nil, err
	}
	profile.duration("sql_build_seconds", phaseStart)
	if arrowResult {
		result, err := backend.queryArrow(ctx, tok, statement)
		handedOff = err == nil
		return result, err
	}

	backend.mu.Lock()
	if backend.closed {
		backend.mu.Unlock()
		return nil, fmt.Errorf("cold backend is closed")
	}
	released := false
	release := func() {
		if !released {
			released = true
			backend.mu.Unlock()
		}
	}
	conn, err := backend.DB.Conn(ctx)
	if err != nil {
		release()
		return nil, err
	}
	// The secret is visible to every connection. Hold the lock until the
	// scan finishes so a second query cannot replace the token mid-read.
	if strings.ContainsAny(tok, "'\\") {
		conn.Close()
		release()
		return nil, fmt.Errorf("refusing to interpolate a token that contains a quote")
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(
		"CREATE OR REPLACE SECRET pelican (TYPE http, EXTRA_HTTP_HEADERS MAP {'Authorization': 'Bearer %s'})",
		tok)); err != nil {
		conn.Close()
		release()
		return nil, fmt.Errorf("pelican secret: %w", err)
	}
	rows, err := conn.QueryContext(ctx, statement)
	if err != nil {
		conn.Close()
		release()
		return nil, err
	}
	return &coldResults{rows: rows, conn: conn, release: release}, nil
}

// readHint reads the version-hint.text file.
func (backend *Backend) readHint(ctx context.Context, tok string) (string, error) {
	hintURL := backend.Table.Location(backend.Lakehouse) + "/metadata/version-hint.text"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, hintURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	client := backend.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("version-hint.text returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	stem := strings.TrimSpace(string(body))
	if !validHintStem(stem) {
		return "", fmt.Errorf("version-hint.text has unexpected contents %q", stem)
	}
	return stem, nil
}

// validHintStem checks if the stem is valid.
func validHintStem(stem string) bool {
	if stem == "" || len(stem) > 128 || strings.Contains(stem, "..") {
		return false
	}
	for _, r := range stem {
		switch {
		case r >= '0' && r <= '9':
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r == '-' || r == '_' || r == '.':
		default:
			return false
		}
	}
	return true
}

// coldResults is the results for the cold backend.
// Implements Results for a DuckDB query against cold storage.
type coldResults struct {
	rows    *sql.Rows
	conn    *sql.Conn
	release func()
	record  *model.Record
	err     error
}

// Err returns the error from the cold results.
func (r *coldResults) Err() error { return r.err }

// Close closes the cold results.
// Releases the database connection.
func (r *coldResults) Close() error {
	err := r.rows.Close()
	if r.conn != nil {
		if cerr := r.conn.Close(); err == nil {
			err = cerr
		}
	}
	r.release()
	return err
}

// Record returns the current row as a Record.
func (r *coldResults) Record() *model.Record { return r.record }

// Next advances the cold results to the next row.
func (r *coldResults) Next() bool {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			r.err = err
		}
		return false
	}
	rec, err := scanColdRecord(r.rows)
	if err != nil {
		r.err = err
		return false
	}
	r.record = rec
	return true
}
