// filter_values_cache.go keeps a snapshot of the portal's rolling app picker
// in memory. The refresh uses the same managed query as an uncached request.
package httpapi

import (
	"context"
	"log"
	"sync/atomic"
	"time"

	"beehive-data-api/internal/backend/tiered"
)

const appFilterValuesStart = "-90d"
const appFilterValuesRefreshTimeout = 2 * time.Minute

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
	go func() {
		svc.refreshAppFilterValues(ctx, cache)
		close(cache.firstRefresh)
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				svc.refreshAppFilterValues(ctx, cache)
				timer.Reset(interval)
			}
		}
	}()
}

func (svc *Service) refreshAppFilterValues(ctx context.Context, cache *appFilterValuesCache) {
	ctx, cancel := context.WithTimeout(ctx, appFilterValuesRefreshTimeout)
	defer cancel()
	asOf := time.Now().UTC()
	req := filterValuesRequest{Start: appFilterValuesStart, Fields: []string{"plugin"}}
	query, err := tiered.ResolveFilterValueBounds(req.query(), asOf)
	if err != nil {
		log.Printf("resolve app filter values refresh: %v", err)
		return
	}
	values, err := svc.queryFilterValues(ctx, query)
	if err != nil {
		log.Printf("refresh app filter values after %s: %v", time.Since(asOf), err)
		return
	}
	cache.snapshot.Store(&appFilterValuesSnapshot{asOf: asOf, values: values})
	log.Printf("app filter values refreshed in %s: %d plugins", time.Since(asOf), len(values["plugin"]))
}
