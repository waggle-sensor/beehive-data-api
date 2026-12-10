// cold_day_index.go selects candidate days from a cached snapshot index.
package cold

import (
	"context"
	"database/sql"
	"strings"
	"time"

	model "beehive-data-api/internal/query"
)

// coldDayIndex owns the in-memory DuckDB table for one snapshot and range.
type coldDayIndex struct {
	metadata   string
	start, end time.Time
	db         *sql.DB
}

type latestIndexFilters struct {
	vsn, name, sensor, plugin any
}

// parseLatestIndexFilters projects equality predicates onto the index columns.
// The observation query still applies all filters to each candidate day.
func parseLatestIndexFilters(filters map[string]string) (latestIndexFilters, bool) {
	var result latestIndexFilters
	for key, value := range filters {
		if strings.ContainsAny(value, "*|") || !model.IsValidFilterString(key) || !model.IsValidFilterString(value) {
			return result, false
		}
		switch key {
		case "vsn":
			result.vsn = value
		case "name":
			result.name = value
		case "sensor":
			result.sensor = value
		case "plugin":
			result.plugin = value
		}
	}
	// A request with only unindexed filters would otherwise probe every occupied day.
	return result, len(filters) == 0 || result != (latestIndexFilters{})
}

const latestCandidateDaysSQL = `
SELECT DISTINCT day
FROM (
    SELECT unnest(days) AS day
    FROM latest_index
    WHERE ($1::VARCHAR IS NULL OR vsn = $1)
      AND ($2::VARCHAR IS NULL OR name = $2)
      AND ($3::VARCHAR IS NULL OR sensor = $3)
      AND ($4::VARCHAR IS NULL OR plugin = $4)
) AS candidates
WHERE day >= $5::DATE AND day <= $6::DATE
ORDER BY day DESC
`

// candidates returns distinct overlapping UTC days. An eligible empty result
// proves there is no cold match.
func (index *coldDayIndex) candidates(ctx context.Context, metadata string, filters latestIndexFilters, start, end time.Time) ([]time.Time, bool, error) {
	if index == nil || metadata != index.metadata || start.Before(index.start) || end.After(index.end) || !end.After(start) {
		return nil, false, nil
	}
	rows, err := index.db.QueryContext(ctx, latestCandidateDaysSQL,
		filters.vsn, filters.name, filters.sensor, filters.plugin,
		start.UTC().Format(time.DateOnly), end.Add(-time.Nanosecond).UTC().Format(time.DateOnly))
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var days []time.Time
	for rows.Next() {
		var day time.Time
		if err = rows.Scan(&day); err != nil {
			return nil, false, err
		}
		days = append(days, day.UTC())
	}
	if err = rows.Err(); err != nil {
		return nil, false, err
	}
	return days, true, nil
}
