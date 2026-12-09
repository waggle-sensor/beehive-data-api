// filter_values_cache.go keeps snapshots of rolling portal menus in memory.
// Background refreshes and cache misses both read managed observations.
package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"beehive-data-api/internal/backend/tiered"
)

const (
	menuFilterValuesStart      = "-90d"
	filterValuesRefreshTimeout = 2 * time.Minute
	filterValuesRetryInitial   = 30 * time.Second
	filterValuesRetryMax       = 2 * time.Minute
	filterValuesRecentLimit    = 64
)

type filterValuesSnapshot struct {
	asOf   time.Time
	values map[string][]string
}

type filterValuesCacheKey struct {
	appOnly bool
	filter  string
}

type filterValuesCache struct {
	interval time.Duration
	mu       sync.RWMutex
	warmed   map[filterValuesCacheKey]struct{}
	entries  map[filterValuesCacheKey]filterValuesSnapshot
}

func (req *filterValuesRequest) isAppPicker() bool {
	return req.Start == menuFilterValuesStart && req.End == "" && len(req.Filter) == 0 &&
		len(req.Fields) == 1 && req.Fields[0] == "plugin"
}

// cacheKey groups projections with identical filters over the rolling
// window. The unfiltered app picker has a separate plugin-only snapshot.
func (req *filterValuesRequest) cacheKey() (filterValuesCacheKey, bool) {
	if req.isAppPicker() {
		return filterValuesCacheKey{appOnly: true}, true
	}
	if req.Start != menuFilterValuesStart || req.End != "" {
		return filterValuesCacheKey{}, false
	}
	var key filterValuesCacheKey
	if len(req.Filter) > 0 {
		// JSON encodes this string map in key order.
		encoded, _ := json.Marshal(req.Filter)
		key.filter = string(encoded)
	}
	return key, true
}

func (cache *filterValuesCache) get(key filterValuesCacheKey) (filterValuesSnapshot, bool) {
	cache.mu.RLock()
	snapshot, ok := cache.entries[key]
	cache.mu.RUnlock()
	return snapshot, ok && time.Since(snapshot.asOf)/3 < cache.interval
}

// store keeps the newest snapshot when a background refresh and a miss race.
func (cache *filterValuesCache) store(key filterValuesCacheKey, snapshot filterValuesSnapshot) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if previous, ok := cache.entries[key]; ok {
		if previous.asOf.After(snapshot.asOf) {
			return
		}
	} else if _, pinned := cache.warmed[key]; !pinned && len(cache.entries) >= filterValuesRecentLimit+len(cache.warmed) {
		var oldestKey filterValuesCacheKey
		var oldest time.Time
		for candidate, entry := range cache.entries {
			if _, pinned := cache.warmed[candidate]; !pinned && (oldest.IsZero() || entry.asOf.Before(oldest)) {
				oldestKey, oldest = candidate, entry.asOf
			}
		}
		delete(cache.entries, oldestKey)
	}
	cache.entries[key] = snapshot
}

// StartFilterValuesCache warms the standard portal menus on independent
// schedules so each menu can refresh and retry independently.
func (svc *Service) StartFilterValuesCache(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	requests := []filterValuesRequest{
		{Start: menuFilterValuesStart, Fields: []string{"plugin"}},
		{Start: menuFilterValuesStart, Fields: menuFilterValueFields},
		{Start: menuFilterValuesStart, Fields: menuFilterValueFields, Filter: map[string]string{"plugin": ".*plugin-iio.*"}},
		{Start: menuFilterValuesStart, Fields: menuFilterValueFields, Filter: map[string]string{"name": "upload"}},
	}
	cache := &filterValuesCache{
		interval: interval,
		warmed:   make(map[filterValuesCacheKey]struct{}, len(requests)),
		entries:  make(map[filterValuesCacheKey]filterValuesSnapshot),
	}
	for _, req := range requests {
		key, _ := req.cacheKey()
		cache.warmed[key] = struct{}{}
	}
	svc.filterValuesCache = cache
	for _, req := range requests {
		key, _ := req.cacheKey()
		go svc.runFilterValuesRefresh(ctx, cache, key, req)
	}
}

// runFilterValuesRefresh schedules each attempt after the previous one
// finishes. A success resets the backoff and resumes the normal interval.
func (svc *Service) runFilterValuesRefresh(ctx context.Context, cache *filterValuesCache, key filterValuesCacheKey, req filterValuesRequest) {
	initialRetry := min(filterValuesRetryInitial, cache.interval)
	maxRetry := min(filterValuesRetryMax, cache.interval)
	retry := initialRetry
	for ctx.Err() == nil {
		started := time.Now()
		err := svc.refreshFilterValues(ctx, cache, key, req)
		if ctx.Err() != nil {
			return
		}
		delay := cache.interval
		if err != nil {
			delay = retry
			retry = min(2*retry, maxRetry)
			log.Printf("refresh filter values start=%s app_only=%t filter=%s after %s: %v; retrying in %s",
				req.Start, key.appOnly, key.filter, time.Since(started), err, delay)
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

func (svc *Service) refreshFilterValues(ctx context.Context, cache *filterValuesCache, key filterValuesCacheKey, req filterValuesRequest) error {
	ctx, cancel := context.WithTimeout(ctx, filterValuesRefreshTimeout)
	defer cancel()
	asOf := time.Now().UTC()
	query, err := tiered.ResolveFilterValueBounds(req.query(), asOf)
	if err != nil {
		return fmt.Errorf("resolve refresh bounds: %w", err)
	}
	values, err := svc.queryFilterValues(ctx, query)
	if err != nil {
		return err
	}
	cache.store(key, filterValuesSnapshot{asOf: asOf, values: values})
	log.Printf("filter values refreshed start=%s app_only=%t filter=%s in %s: %d fields",
		req.Start, key.appOnly, key.filter, time.Since(asOf), len(values))
	return nil
}
