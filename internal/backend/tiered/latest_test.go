package tiered

import (
	"context"
	"maps"
	"testing"
	"time"

	model "beehive-data-api/internal/query"
)

const indexTestMetadata = "https://lake.example/sage/observations/metadata/1.metadata.json"

type latestColdQueryFunc func(context.Context, *model.Query) (model.Results, error)

func (query latestColdQueryFunc) Query(ctx context.Context, q *model.Query) (model.Results, error) {
	return query(ctx, q)
}

type indexedColdBackend struct {
	model.Backend
	candidates func(context.Context, map[string]string, time.Time, time.Time) ([]time.Time, bool)
}

func (backend indexedColdBackend) LatestCandidateDays(ctx context.Context, filters map[string]string, start, end time.Time) ([]time.Time, bool) {
	return backend.candidates(ctx, filters, start, end)
}

func TestLatestIndexKeepsUnindexedFiltersOnCandidateDays(t *testing.T) {
	filters := map[string]string{"vsn": "W067", "name": "env.temperature", "deviceName": "LoRa device"}
	want := rec(t, "2024-05-05T16:08:50.787289908Z", "env.temperature")
	want.Meta["deviceName"] = filters["deviceName"]
	var starts []string
	cold := latestColdQueryFunc(func(_ context.Context, query *model.Query) (model.Results, error) {
		if !maps.Equal(query.Filter, filters) {
			t.Fatalf("Iceberg filters = %v, want %v", query.Filter, filters)
		}
		starts = append(starts, query.Start)
		if query.Start == "2024-05-05T00:00:00Z" {
			return model.SingleRecordResult(want), nil
		}
		return &emptyResults{}, nil
	})
	backend := &Backend{Cold: indexedColdBackend{Backend: cold,
		candidates: func(_ context.Context, received map[string]string, _, _ time.Time) ([]time.Time, bool) {
			if !maps.Equal(received, filters) {
				t.Fatalf("candidate filters = %v, want %v", received, filters)
			}
			return []time.Time{
				mustTime(t, "2024-05-07T00:00:00Z"),
				mustTime(t, "2024-05-05T00:00:00Z"),
			}, true
		},
	}}
	ctx := model.WithColdMetadata(context.Background(), indexTestMetadata)
	start := mustTime(t, "2024-04-01T00:00:00Z")
	end := mustTime(t, "2024-05-10T00:00:00Z")
	results, err := backend.queryLatest(ctx, &model.Query{Latest: true, Filter: maps.Clone(filters)}, start, end, end)
	if err != nil {
		t.Fatal(err)
	}
	defer results.Close()
	if !results.Next() || results.Record().Timestamp != want.Timestamp || results.Next() {
		t.Fatal("expected the older observation matching the device filter")
	}
	if len(starts) != 2 || starts[0] != "2024-05-07T00:00:00Z" || starts[1] != "2024-05-05T00:00:00Z" {
		t.Fatalf("unexpected cold windows: %v", starts)
	}
}

func TestLatestColdIndexRoutesHitsAndMisses(t *testing.T) {
	ctx := model.WithColdMetadata(context.Background(), indexTestMetadata)
	start := mustTime(t, "2024-04-01T00:00:00Z")
	end := mustTime(t, "2024-05-07T17:00:00Z")
	border := mustTime(t, "2024-05-10T00:00:00Z")
	point := rec(t, "2024-05-07T16:08:50.787289908Z", "env.temperature")
	query := &model.Query{Latest: true, Filter: map[string]string{"vsn": "W067", "name": point.Name, "sensor": "es642"}}
	cold := &recordingBackend{records: []*model.Record{point}}
	var lookups int
	backend := &Backend{Cold: indexedColdBackend{Backend: cold,
		candidates: func(ctx context.Context, filters map[string]string, _, _ time.Time) ([]time.Time, bool) {
			lookups++
			if model.ColdMetadata(ctx) != indexTestMetadata {
				return nil, false
			}
			if filters["name"] == "env.missing" {
				return nil, true
			}
			return []time.Time{mustTime(t, "2024-05-07T00:00:00Z")}, true
		},
	}}
	result, err := backend.queryLatest(ctx, query, start, end, border)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Next() || result.Record().Timestamp != point.Timestamp || result.Next() {
		t.Fatal("expected the exact point")
	}
	if cold.calls != 1 || cold.got.Start != "2024-05-07T00:00:00Z" || cold.got.End != end.Format(time.RFC3339Nano) {
		t.Fatalf("queried wrong window: %+v", cold.got)
	}

	delete(query.Filter, "name")
	result, err = backend.queryLatest(ctx, query, start, end, border)
	if err != nil || !result.Next() || cold.calls != 2 || cold.got.Start != "2024-05-07T00:00:00Z" {
		t.Fatalf("omitted name did not use the index: calls=%d error=%v", cold.calls, err)
	}

	query.Filter["name"] = "env.missing"
	result, err = backend.queryLatest(ctx, query, start, end, border)
	if err != nil || result.Next() || cold.calls != 2 {
		t.Fatalf("indexed miss read cold: calls=%d error=%v", cold.calls, err)
	}

	hot := &recordingBackend{records: []*model.Record{rec(t, "2024-05-10T12:00:00Z", "env.missing")}}
	backend.Hot = hot
	result, err = backend.queryLatest(ctx, query, start, border.Add(24*time.Hour), border)
	if err != nil || !result.Next() || hot.calls != 1 || cold.calls != 2 || lookups != 3 {
		t.Fatalf("hot hit did not bypass the index: hot=%d cold=%d error=%v", hot.calls, cold.calls, err)
	}

	_, err = backend.queryLatest(model.WithColdMetadata(ctx, indexTestMetadata+".new"), query, start, end, border)
	if err != nil || cold.calls != 3 {
		t.Fatalf("snapshot mismatch did not scan: calls=%d error=%v", cold.calls, err)
	}
}
