// latest.go answers `latest: true` without a spanning scan. Hot is searched
// first. A miss walks Iceberg newest-first in growing UTC-day windows and
// returns the single newest matching observation.

package tiered

import (
	"context"
	"fmt"
	"time"

	model "beehive-data-api/internal/query"
)

// queryLatest searches disjoint windows newest first and returns at most one
// row. A point found in a newer window is newer than any point in the remaining
// history, so the walk stops at the first hit. A bucket override is checked
// before cold is read.
func (backend *Backend) queryLatest(ctx context.Context, query *model.Query, start, end, border time.Time) (model.Results, error) {
	if !end.After(start) {
		return &emptyResults{}, nil
	}
	if query.Bucket != nil && start.Before(border) {
		validator, ok := backend.Cold.(model.PlannedSourceBackend)
		if !ok {
			return nil, fmt.Errorf("cold query does not cover requested bucket")
		}
		if err := validator.ValidateSourceBucket(query); err != nil {
			return nil, err
		}
	}
	if end.After(border) {
		hot := *query
		hot.Start = maxTimeBound(start, border).UTC().Format(time.RFC3339Nano)
		point, err := readLatestWindow(ctx, backend.Hot, &hot)
		if err != nil {
			return nil, err
		}
		if point != nil {
			return model.SingleRecordResult(point), nil
		}
		end = border
	}

	// Clip the first window to the newest UTC day. Subsequent batches
	// span 1, 2, 4, ... whole days, clipped at the requested start.
	for days := 1; end.After(start); days *= 2 {
		day := end.Add(-time.Nanosecond).UTC()
		midnight := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
		windowStart := maxTimeBound(start, midnight.AddDate(0, 0, 1-days))
		cold := *query
		cold.Start = windowStart.UTC().Format(time.RFC3339Nano)
		cold.End = end.UTC().Format(time.RFC3339Nano)
		point, err := readLatestWindow(ctx, backend.Cold, &cold)
		if err != nil {
			return nil, err
		}
		if point != nil {
			return model.SingleRecordResult(point), nil
		}
		end = windowStart
	}
	return &emptyResults{}, nil
}

// readLatestWindow queries one window and keeps its newest point. The child
// stream is closed before the next window runs.
func readLatestWindow(ctx context.Context, backend model.Backend, query *model.Query) (*model.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results, err := backend.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return model.ReadLatest(ctx, results)
}

// maxTimeBound returns the later of two instants. It clips a hot start to the
// border and a cold window start to the requested range.
func maxTimeBound(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
