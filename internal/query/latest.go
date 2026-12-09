// latest.go reduces a result stream to its newest matching point.
// The public `latest` flag uses this after each window read so callers get
// zero or one row in the normal query response.

package query

import (
	"context"
	"errors"
	"fmt"
)

// EarliestLatestStart is the lower nanosecond timestamp supported by InfluxDB.
// An omitted latest start is rewritten to this instant so Flux still receives
// a range.
const EarliestLatestStart = "1677-09-21T00:12:43.145224194Z"

// ReadLatest reduces a result stream to its newest point and closes the stream.
// The current row is copied because backends may reuse that buffer. A close
// error is joined with ErrResourceClosureUncertain so a managed read grant
// can stay until expiry if closure is uncertain.
func ReadLatest(ctx context.Context, results Results) (latest *Record, err error) {
	if results == nil {
		return nil, fmt.Errorf("latest lookup returned no result stream")
	}
	defer func() {
		if closeErr := results.Close(); closeErr != nil {
			err = errors.Join(err, ErrResourceClosureUncertain, closeErr)
		}
	}()
	for ctx.Err() == nil && results.Next() {
		if record := results.Record(); record != nil && (latest == nil || record.Timestamp.After(latest.Timestamp)) {
			copy := *record
			latest = &copy
		}
	}
	return latest, errors.Join(results.Err(), ctx.Err())
}

// SingleRecordResult exposes an optional point in the normal query response.
// A nil record is an empty stream.
func SingleRecordResult(record *Record) Results { return &singleRecord{record: record} }

// singleRecord is a one-row Results used by latest lookups.
type singleRecord struct {
	record *Record
	read   bool
}

// Next yields the stored point once.
func (r *singleRecord) Next() bool {
	if r.read || r.record == nil {
		return false
	}
	r.read = true
	return true
}

// Record returns the stored point after Next has succeeded.
func (r *singleRecord) Record() *Record { return r.record }

// Err reports no iteration error; failures are returned from ReadLatest.
func (r *singleRecord) Err() error { return nil }

// Close is a no-op. The inner stream was already closed by ReadLatest.
func (r *singleRecord) Close() error { return nil }
