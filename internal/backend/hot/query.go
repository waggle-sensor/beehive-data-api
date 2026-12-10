// query.go builds the Flux script for one hot query. The bucket is always
// the configured bucket, and a name starting with "_" is rejected.

package hot

import (
	model "beehive-data-api/internal/query"
	"fmt"
	"sort"
	"strings"
)

// buildFluxQuery builds a Flux query string for InfluxDB from a bucket name and Query
// for the hot backend.
func buildFluxQuery(bucket string, query *model.Query) (string, error) {
	if query.Latest && query.Start == "" {
		bounded := *query
		bounded.Start = model.EarliestLatestStart
		query = &bounded
	}
	// override bucket if part of query
	if query.Bucket != nil {
		bucket = *query.Bucket
	}

	// we assume buckets starting with _ are private
	if strings.HasPrefix(bucket, "_") {
		return "", fmt.Errorf("not authorized to access bucket %q", bucket)
	}

	// start query out with data bucket
	parts := []string{
		fmt.Sprintf(`from(bucket:"%s")`, bucket),
	}

	// add range subquery, if not empty
	rangeSubquery, err := buildRangeSubquery(query)
	if err != nil {
		return "", err
	}
	if rangeSubquery != "" {
		parts = append(parts, rangeSubquery)
	}

	// add filter subquery, if not empty
	filterSubquery, err := buildFilterSubquery(query)
	if err != nil {
		return "", err
	}
	if filterSubquery != "" {
		parts = append(parts, filterSubquery)
	}

	if query.Head != nil && query.Tail != nil {
		return "", fmt.Errorf("head and tail cannot both be specified")
	}

	// add head subquery if included
	if query.Head != nil {
		parts = append(parts, fmt.Sprintf("limit(n:%d)", *query.Head))
	}

	// add tail subquery if included
	if query.Latest {
		// Keep one candidate per Flux table without regrouping mixed value types.
		parts = append(parts, "tail(n:1)")
	} else if query.Tail != nil {
		parts = append(parts, fmt.Sprintf("tail(n:%d)", *query.Tail))
	}

	// ensure window is not used without aggregation function
	if query.Window != nil && query.Func == nil {
		return "", fmt.Errorf("window cannot be used without aggregation function")
	}

	// add aggregation subqueries if included
	if query.Func != nil && query.Window != nil {
		parts = append(parts, fmt.Sprintf("aggregateWindow(every: %s, fn: %s)", *query.Window, *query.Func))
	} else if query.Func != nil {
		fn := *query.Func
		switch fn {
		case "mean":
			parts = append(parts, "mean()")
		case "min":
			parts = append(parts, "min()")
		case "max":
			parts = append(parts, "max()")
		case "sum":
			parts = append(parts, "sum()")
		case "count":
			parts = append(parts, "count()")
		default:
			return "", fmt.Errorf("unsupported function")
		}
	}

	return strings.Join(parts, " |> "), nil
}

// buildRangeSubquery is the Flux range() clause. End is Flux stop, which is exclusive.
func buildRangeSubquery(query *model.Query) (string, error) {
	var parts []string
	if !model.IsValidFilterString(query.Start) {
		return "", fmt.Errorf("invalid start timestamp %q", query.Start)
	}
	if !model.IsValidFilterString(query.End) {
		return "", fmt.Errorf("invalid end timestamp %q", query.End)
	}
	if query.Start != "" {
		parts = append(parts, "start:"+query.Start)
	}
	if query.End != "" {
		parts = append(parts, "stop:"+query.End)
	}
	if len(parts) > 0 {
		return fmt.Sprintf(`range(%s)`, strings.Join(parts, ",")), nil
	}
	return "", nil
}

// Waggle and InfluxDB use slightly different field names in at least one case, so
// we keep a map to document and translate between them when needed.
var fieldRenameMap = map[string]string{
	"name": "_measurement",
}

// buildFilterSubquery is one Flux filter() per field. Public names are
// translated, including name to _measurement.
func buildFilterSubquery(query *model.Query) (string, error) {
	predicate, err := buildFilterPredicate(query.Filter)
	if err != nil || predicate == "" {
		return "", err
	}
	return "filter(fn: (r) => " + predicate + ")", nil
}

// buildFilterPredicate keeps the filter semantics shared by observation
// queries and filter value lookups.
func buildFilterPredicate(filters map[string]string) (string, error) {
	var parts []string
	for field, pattern := range filters {
		if !model.IsValidFilterString(field) {
			return "", fmt.Errorf("invalid filter field name %q", field)
		}
		if !model.IsValidFilterString(pattern) {
			return "", fmt.Errorf("invalid filter field pattern %q", pattern)
		}

		// rename field, if needed
		if s, ok := fieldRenameMap[field]; ok {
			field = s
		}

		// handle wildcard or exact match. (this may not actually be an optimization)
		// TODO(sean) use regexp.QuoteMeta instead of manually using ReplaceAll.
		switch {
		case strings.Contains(pattern, "|"):
			parts = append(parts, fmt.Sprintf("r.%s =~ /^(%s)$/", field, strings.ReplaceAll(pattern, "/", "\\/")))
		case strings.Contains(pattern, "*"):
			parts = append(parts, fmt.Sprintf("r.%s =~ /^%s$/", field, strings.ReplaceAll(pattern, "/", "\\/")))
		default:
			parts = append(parts, fmt.Sprintf("r.%s == \"%s\"", field, pattern))
		}
	}

	sort.Strings(parts)
	return strings.Join(parts, " and "), nil
}

// buildFilterValuesFlux uses the tag lookup for the unfiltered app list and
// shares one series selection across the fields in other lookups.
func buildFilterValuesFlux(bucket string, query *model.Query) (string, error) {
	source, err := buildFluxQuery(bucket, query)
	if err != nil {
		return "", err
	}
	if len(query.FilterValueFields) == 1 && query.FilterValueFields[0] == "plugin" && len(query.Filter) == 0 {
		if query.Bucket != nil {
			bucket = *query.Bucket
		}
		return fmt.Sprintf(`import "influxdata/influxdb/schema"
schema.tagValues(bucket: %q, tag: "plugin", start: %s, stop: %s, predicate: (r) => exists r.plugin) |> yield(name: "plugin")
`, bucket, query.Start, query.End), nil
	}
	// Tags and the measurement are constant in each Flux series table.
	// One matching point per table is enough to determine tag presence.
	var script strings.Builder
	fmt.Fprintf(&script, "series = %s |> first()\n", source)
	for _, field := range query.FilterValueFields {
		tag := field
		if renamed, ok := fieldRenameMap[field]; ok {
			tag = renamed
		}
		fmt.Fprintf(&script, "series |> filter(fn: (r) => exists r.%s) |> keep(columns: [%q]) |> group() |> distinct(column: %q) |> yield(name: %q)\n",
			tag, tag, tag, field)
	}
	return script.String(), nil
}
