// filter_values.go serves the tag values someone can filter by. Each backend
// returns distinct field/value pairs from its part of the requested range.
// This handler combines the pairs into one sorted list per requested field.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"beehive-data-api/internal/backend/tiered"
	model "beehive-data-api/internal/query"
)

var menuFilterValueFields = []string{"plugin", "vsn", "name", "sensor", "task", "deviceName"}

// filterValuesRequest uses the service's default bucket and accepts only the
// time bounds, fields, and filters needed for lookups.
type filterValuesRequest struct {
	Start  string            `json:"start"`
	End    string            `json:"end"`
	Fields []string          `json:"fields"`
	Filter map[string]string `json:"filter"`
}

// isFilterValueField limits both projections and predicates to fields.
func isFilterValueField(field string) bool {
	return slices.Contains(menuFilterValueFields, field)
}

// ServeFilterValues handles POST /api/v1/filter-values. It reads and closes
// the backend results before sending JSON so a failed read cannot return a
// partial result as a successful response.
func (svc *Service) ServeFilterValues(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Expose-Headers", "X-Filter-Values-Cache, X-Filter-Values-As-Of")
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodOptions {
		w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST, OPTIONS")
		writeFilterValuesError(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	defer r.Body.Close()
	req, err := parseFilterValues(r.Body)
	if err != nil {
		writeFilterValuesError(w, http.StatusBadRequest, err.Error())
		return
	}
	asOf := time.Now().UTC()
	query, err := tiered.ResolveFilterValueBounds(req.query(), asOf)
	if err != nil {
		writeFilterValuesError(w, http.StatusBadRequest, err.Error())
		return
	}
	values, err := svc.resolveFilterValues(w.Header(), r.Context(), req, query, asOf)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		log.Printf("filter values query: %v", err)
		writeFilterValuesError(w, http.StatusInternalServerError, "filter values query failed")
		return
	}
	if err := json.NewEncoder(w).Encode(values); err != nil {
		log.Printf("write filter values: %v", err)
	}
}

// resolveFilterValues uses a snapshot only when the rolling window and
// filters match. Explicit time ranges always read managed observations.
func (svc *Service) resolveFilterValues(header http.Header, ctx context.Context, req *filterValuesRequest, query *model.Query, asOf time.Time) (map[string][]string, error) {
	key, eligible := req.cacheKey()
	cache := svc.filterValuesCache
	if cache == nil || !eligible {
		return svc.queryFilterValues(ctx, query)
	}
	if cached, ok := cache.get(key); ok {
		header.Set("X-Filter-Values-Cache", "hit")
		header.Set("X-Filter-Values-As-Of", cached.asOf.Format(time.RFC3339Nano))
		return selectFilterValueFields(cached.values, req.Fields), nil
	}

	header.Set("X-Filter-Values-Cache", "miss")
	if !key.appOnly {
		// Capture every menu field so other projections of this filter can
		// reuse the result without issuing another backend query.
		query.FilterValueFields = menuFilterValueFields
	}
	values, err := svc.queryFilterValues(ctx, query)
	if err != nil {
		return nil, err
	}
	cache.store(key, filterValuesSnapshot{asOf: asOf, values: values})
	return selectFilterValueFields(values, req.Fields), nil
}

func selectFilterValueFields(values map[string][]string, fields []string) map[string][]string {
	selected := make(map[string][]string, len(fields))
	for _, field := range fields {
		selected[field] = values[field]
	}
	return selected
}

// queryFilterValues owns the managed results through iteration and closure.
func (svc *Service) queryFilterValues(ctx context.Context, query *model.Query) (map[string][]string, error) {
	results, err := svc.backend.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	values, readErr := collectFilterValues(results, query.FilterValueFields)
	return values, errors.Join(readErr, results.Close(), ctx.Err())
}

func (req *filterValuesRequest) query() *model.Query {
	return &model.Query{Start: req.Start, End: req.End, Filter: req.Filter, FilterValueFields: req.Fields}
}

// parseFilterValues validates the request before looking up cached values or querying storage.
func parseFilterValues(body io.Reader) (*filterValuesRequest, error) {
	var req filterValuesRequest
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return nil, fmt.Errorf("expected one JSON request")
	}
	if len(req.Fields) == 0 {
		return nil, fmt.Errorf("fields must contain at least one filter field")
	}
	seen := make(map[string]bool, len(req.Fields))
	for _, field := range req.Fields {
		if !isFilterValueField(field) || seen[field] {
			return nil, fmt.Errorf("invalid or duplicate field %q", field)
		}
		seen[field] = true
	}
	for field, pattern := range req.Filter {
		if !isFilterValueField(field) || !model.IsValidFilterString(pattern) || strings.Contains(pattern, `\`) {
			return nil, fmt.Errorf("invalid filter for %q", field)
		}
		if strings.ContainsAny(pattern, "|*") {
			if _, err := regexp.Compile(pattern); err != nil {
				return nil, fmt.Errorf("invalid filter for %q: %w", field, err)
			}
		}
	}
	return &req, nil
}

// collectFilterValues combines values from all queried tiers. A value that
// exists on both sides of the frontier appears once, and requested fields
// with no matches still get an empty JSON array.
func collectFilterValues(results model.Results, fields []string) (map[string][]string, error) {
	seen := make(map[string]map[string]struct{}, len(fields))
	values := make(map[string][]string, len(fields))
	for _, field := range fields {
		seen[field] = make(map[string]struct{})
		values[field] = []string{}
	}
	for results.Next() {
		record := results.Record()
		fieldSeen, ok := seen[record.Name]
		if !ok {
			return nil, fmt.Errorf("unexpected filter field %q", record.Name)
		}
		var value string
		switch raw := record.Value.(type) {
		case string:
			value = raw
		case json.RawMessage:
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unexpected filter value type %T", raw)
		}
		if value == "" {
			continue
		}
		if _, ok := fieldSeen[value]; !ok {
			fieldSeen[value] = struct{}{}
			values[record.Name] = append(values[record.Name], value)
		}
	}
	for _, list := range values {
		sort.Strings(list)
	}
	return values, results.Err()
}

// writeFilterValuesError uses the JSON error format consumed by the portal.
func writeFilterValuesError(w http.ResponseWriter, status int, message string) {
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]string{"error": message}); err != nil {
		log.Printf("write filter values error: %v", err)
	}
}
