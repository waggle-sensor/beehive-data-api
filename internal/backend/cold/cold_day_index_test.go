package cold

import (
	"context"
	"testing"
	"time"
)

func mustIndexTime(t *testing.T, value string) time.Time {
	t.Helper()
	stamp, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		t.Fatal(err)
	}
	return stamp
}

const indexTestMetadata = "https://lake.example/sage/observations/metadata/1.metadata.json"

func TestColdDayIndexCoverageAndExactFilters(t *testing.T) {
	index, err := decodeLatestParquet(context.Background(), testLatestParquet(t), indexTestMetadata)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { index.db.Close() })
	start := mustIndexTime(t, "2024-04-01T00:00:00Z")
	end := mustIndexTime(t, "2024-05-07T00:00:00Z")
	key := map[string]string{"vsn": "W067", "name": "env.temperature", "sensor": "es642"}
	withExtra := map[string]string{"vsn": "W067", "name": "env.temperature", "sensor": "es642", "task": "p"}
	wildcard := map[string]string{"vsn": "W067", "name": "env.*", "sensor": "es642"}
	missing := map[string]string{"vsn": "W067", "name": "env.missing", "sensor": "es642"}
	for _, test := range []struct {
		name, metadata string
		filters        map[string]string
		start, end     time.Time
		wantDays       int
		eligible       bool
	}{
		{"exclusive day end", indexTestMetadata, key, start, end, 1, true},
		{"missing key", indexTestMetadata, missing, start, end, 0, true},
		{"omitted name", indexTestMetadata, map[string]string{"vsn": "W067", "sensor": "es642"},
			start, mustIndexTime(t, "2024-05-09T00:00:00Z"), 3, true},
		{"omitted sensor includes sensorless day", indexTestMetadata, map[string]string{"name": "env.humidity", "vsn": "W067"},
			start, mustIndexTime(t, "2024-05-10T00:00:00Z"), 2, true},
		{"omitted vsn includes missing vsn", indexTestMetadata, map[string]string{"name": "env.humidity", "sensor": "es642"},
			start, mustIndexTime(t, "2024-05-11T00:00:00Z"), 2, true},
		{"omitted all filters", indexTestMetadata, nil,
			start, mustIndexTime(t, "2024-05-11T00:00:00Z"), 5, true},
		{"exact plugin", indexTestMetadata, map[string]string{"name": "env.temperature", "plugin": "app1"},
			start, mustIndexTime(t, "2024-05-08T00:00:00Z"), 1, true},
		{"supplied empty sensor is not omitted", indexTestMetadata, map[string]string{"sensor": ""},
			start, mustIndexTime(t, "2024-05-11T00:00:00Z"), 0, true},
		{"other snapshot", indexTestMetadata + ".new", key, start, end, 0, false},
		{"no pinned snapshot", "", key, start, end, 0, false},
		{"start outside index", indexTestMetadata, key, start.Add(-time.Nanosecond), end, 0, false},
		{"end outside index", indexTestMetadata, key, start, index.end.Add(time.Nanosecond), 0, false},
		{"extra equality predicate", indexTestMetadata, withExtra, start, end, 1, true},
		{"only unindexed predicates", indexTestMetadata, map[string]string{"deviceName": "test device"},
			start, end, 0, false},
		{"regex predicate", indexTestMetadata, wildcard, start, end, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			args, supported := parseLatestIndexFilters(test.filters)
			var days []time.Time
			var eligible bool
			if supported {
				days, eligible, err = index.candidates(context.Background(), test.metadata, args, test.start, test.end)
				if err != nil {
					t.Fatal(err)
				}
			}
			if eligible != test.eligible || len(days) != test.wantDays {
				t.Fatalf("days=%v, eligible=%t; want %d, %t", days, eligible, test.wantDays, test.eligible)
			}
			if test.name == "exclusive day end" && days[0].Format(time.DateOnly) != "2024-05-05" {
				t.Fatalf("candidate day = %s", days[0])
			}
		})
	}
}
