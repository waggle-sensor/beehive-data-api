// filter_values_cache.go keeps a snapshot of the portal's rolling app picker
// in memory. The refresh uses the same managed query as an uncached request.
package httpapi

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"beehive-data-api/internal/backend/tiered"
)

const (
	appFilterValuesStart          = "-90d"
	appFilterValuesRefreshTimeout = 2 * time.Minute
	appFilterValuesRetryInitial   = 30 * time.Second
	appFilterValuesRetryMax       = 2 * time.Minute
)

type appFilterValuesSnapshot struct {
	asOf   time.Time
	values map[string][]string
}

type appFilterValuesCache struct {
	snapshot     atomic.Pointer[appFilterValuesSnapshot]
	firstRefresh chan struct{}
	interval     time.Duration
}

func (req *filterValuesRequest) isAppPicker() bool {
	return req.Start == appFilterValuesStart && req.End == "" && len(req.Filter) == 0 &&
		len(req.Fields) == 1 && req.Fields[0] == "plugin"
}

// get waits for the startup refresh if needed. Once that attempt is done,
// missing or expired snapshots fall back to a live query.
func (cache *appFilterValuesCache) get(ctx context.Context) *appFilterValuesSnapshot {
	select {
	case <-ctx.Done():
		return nil
	case <-cache.firstRefresh:
	}
	snapshot := cache.snapshot.Load()
	if snapshot == nil || time.Since(snapshot.asOf)/3 >= cache.interval {
		return nil
	}
	return snapshot
}

// StartAppFilterValuesCache starts warming the picker before the HTTP service
// begins accepting requests. Call once at startup. Zero disables the cache.
func (svc *Service) StartAppFilterValuesCache(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	cache := &appFilterValuesCache{firstRefresh: make(chan struct{}), interval: interval}
	svc.appFilterValues = cache
	go svc.runAppFilterValuesRefresh(ctx, cache)
}

// runAppFilterValuesRefresh schedules each attempt after the previous one
// finishes. A success resets the backoff and resumes the normal interval.
func (svc *Service) runAppFilterValuesRefresh(ctx context.Context, cache *appFilterValuesCache) {
	initialRetry := min(appFilterValuesRetryInitial, cache.interval)
	maxRetry := min(appFilterValuesRetryMax, cache.interval)
	retry := initialRetry
	firstRefresh := cache.firstRefresh
	for {
		started := time.Now()
		err := svc.refreshAppFilterValues(ctx, cache)
		if firstRefresh != nil {
			close(firstRefresh)
			firstRefresh = nil
		}
		if ctx.Err() != nil {
			return
		}

		delay := cache.interval
		if err != nil {
			delay = retry
			retry = min(2*retry, maxRetry)
			log.Printf("refresh app filter values after %s: %v; retrying in %s", time.Since(started), err, delay)
		} else {
			retry = initialRetry
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (svc *Service) refreshAppFilterValues(ctx context.Context, cache *appFilterValuesCache) error {
	ctx, cancel := context.WithTimeout(ctx, appFilterValuesRefreshTimeout)
	defer cancel()
	asOf := time.Now().UTC()
	req := filterValuesRequest{Start: appFilterValuesStart, Fields: []string{"plugin"}}
	query, err := tiered.ResolveFilterValueBounds(req.query(), asOf)
	if err != nil {
		return fmt.Errorf("resolve refresh bounds: %w", err)
	}
	values, err := svc.queryFilterValues(ctx, query)
	if err != nil {
		return err
	}
	cache.snapshot.Store(&appFilterValuesSnapshot{asOf: asOf, values: values})
	log.Printf("app filter values refreshed in %s: %d plugins", time.Since(asOf), len(values["plugin"]))
	return nil
}
