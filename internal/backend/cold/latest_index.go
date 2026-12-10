// latest_index.go fetches the standalone index for a pinned Iceberg metadata file.
package cold

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	model "beehive-data-api/internal/query"
)

// EnableLatestIndex opts into loading indexes for pinned managed snapshots.
// Configure it before serving requests.
func (backend *Backend) EnableLatestIndex() {
	backend.latestIndex.fetch = backend.fetchLatestIndex
}

// LatestCandidateDays returns days that may contain observations for the
// original filters. An eligible empty list proves the cold range has no match.
func (backend *Backend) LatestCandidateDays(ctx context.Context, filters map[string]string, start, end time.Time) ([]time.Time, bool) {
	return backend.latestIndex.candidates(ctx, model.ColdMetadata(ctx), filters, start, end)
}

// fetchLatestIndex reads a bounded, table-scoped Parquet object. A missing
// object indicates that the pinned snapshot has no published index.
func (backend *Backend) fetchLatestIndex(ctx context.Context, metadata string) ([]byte, error) {
	prefix := backend.Table.Location(backend.Lakehouse) + "/metadata/"
	stem, ok := strings.CutPrefix(metadata, prefix)
	stem, suffix := strings.CutSuffix(stem, ".metadata.json")
	if !ok || !suffix || !validHintStem(stem) {
		return nil, fmt.Errorf("invalid latest index snapshot location")
	}
	location := backend.Lakehouse + "/indexes/" + backend.Table.Name() + "/" +
		backend.Table.Namespace() + "-" + stem + ".parquet"
	indexURL, err := url.Parse(location)
	if err != nil || indexURL.Scheme != "https" || indexURL.Host == "" ||
		indexURL.User != nil || indexURL.RawQuery != "" || indexURL.Fragment != "" {
		return nil, fmt.Errorf("invalid latest index object URL")
	}
	tokenScope, ok := strings.CutPrefix(indexURL.Path, "/sage")
	if !ok || !strings.HasPrefix(tokenScope, "/") {
		return nil, fmt.Errorf("latest index is outside the Pelican namespace")
	}
	key, err := loadPelicanKey(backend.KeyPath)
	if err != nil {
		return nil, err
	}
	token, err := mintSciToken(key, "read:"+tokenScope, time.Now(), time.Minute)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := *backend.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return nil, nil
	case http.StatusOK:
	default:
		return nil, fmt.Errorf("latest index returned HTTP %d", resp.StatusCode)
	}
	const maxBytes = 64 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("latest index exceeds %d bytes", maxBytes)
	}
	return raw, err
}
