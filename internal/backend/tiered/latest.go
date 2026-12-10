// latest.go answers `latest: true` without a spanning per-series scan. Hot is
// searched first. A miss checks the newest UTC day in Iceberg, then one
// remaining-range `ORDER BY timestamp DESC LIMIT 1` for older points.

package tiered

import (
	"context"
	"fmt"
	"log"
	"time"

	model "beehive-data-api/internal/query"
)

// latestCandidateSource optionally narrows a cold search to candidate days.
type latestCandidateSource interface {
	LatestCandidateDays(context.Context, map[string]string, time.Time, time.Time) ([]time.Time, bool)
}

// queryLatest returns at most one row. Hot is searched first. Cold uses one
// newest-day probe, then a single remaining-range read. Growing day batches
// were too expensive for points that last appeared years ago: each miss still
// opened Iceberg, and the final 512–1024 day window timed out. A bucket
// override is checked before cold is read.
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

	if !end.After(start) {
		return &emptyResults{}, nil
	}

	var days []time.Time
	var eligible bool
	if source, ok := backend.Cold.(latestCandidateSource); ok {
		days, eligible = source.LatestCandidateDays(ctx, query.Filter, start, end)
	}
	if eligible {
		log.Printf("latest cold index used: %d candidate days", len(days))
		for _, day := range days {
			windowEnd := day.AddDate(0, 0, 1)
			if end.Before(windowEnd) {
				windowEnd = end
			}
			cold := *query
			cold.Start = maxTimeBound(start, day).UTC().Format(time.RFC3339Nano)
			cold.End = windowEnd.UTC().Format(time.RFC3339Nano)
			point, err := readLatestWindow(ctx, backend.Cold, &cold)
			if err != nil {
				return nil, err
			}
			if point != nil {
				return model.SingleRecordResult(point), nil
			}
		}
		return &emptyResults{}, nil
	}

	day := end.Add(-time.Nanosecond).UTC()
	midnight := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	newestDay := maxTimeBound(start, midnight)
	if newestDay.Before(end) {
		cold := *query
		cold.Start = newestDay.UTC().Format(time.RFC3339Nano)
		cold.End = end.UTC().Format(time.RFC3339Nano)
		point, err := readLatestWindow(ctx, backend.Cold, &cold)
		if err != nil {
			return nil, err
		}
		if point != nil {
			return model.SingleRecordResult(point), nil
		}
		end = newestDay
	}

	if !end.After(start) {
		return &emptyResults{}, nil
	}
	rest := *query
	rest.Start = start.UTC().Format(time.RFC3339Nano)
	rest.End = end.UTC().Format(time.RFC3339Nano)
	point, err := readLatestWindow(ctx, backend.Cold, &rest)
	if err != nil {
		return nil, err
	}
	if point != nil {
		return model.SingleRecordResult(point), nil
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
