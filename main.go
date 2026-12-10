// Command beehive-data-api serves measurements from InfluxDB and, when a
// lakehouse is configured, an Iceberg cold tier. Cold routing stays off
// until COLD_LAKEHOUSE is set.

package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"beehive-data-api/internal/arrowio"
	"beehive-data-api/internal/backend/cold"
	"beehive-data-api/internal/backend/hot"
	"beehive-data-api/internal/backend/tiered"
	"beehive-data-api/internal/httpapi"
	model "beehive-data-api/internal/query"
)

func main() {
	addr := flag.String("addr", ":10000", "service addr")
	arrowCompressionFlag := flag.String("arrow.compression", getenv("ARROW_COMPRESSION", "zstd"), "Arrow IPC compression: none, zstd, or lz4")
	influxdbURL := flag.String("influxdb.url", getenv("INFLUXDB_URL", "http://localhost:8086"), "influxdb url")
	influxdbToken := flag.String("influxdb.token", getenv("INFLUXDB_TOKEN", ""), "influxdb token")
	influxdbBucket := flag.String("influxdb.bucket", getenv("INFLUXDB_BUCKET", ""), "influxdb bucket")
	influxdbTimeout := flag.Duration("influxdb.timeout", mustParseDuration(getenv("INFLUXDB_TIMEOUT", "15m")), "influxdb client timeout")
	coldLakehouse := flag.String("cold.lakehouse", getenv("COLD_LAKEHOUSE", ""), "Iceberg lakehouse URL on Pelican; enables the tiered backend when set")
	coldNamespace := flag.String("cold.namespace", getenv("COLD_NAMESPACE", model.DefaultNamespace), "Iceberg namespace")
	coldTableName := flag.String("cold.table-name", getenv("COLD_TABLE_NAME", model.DefaultTableName), "Iceberg table name")
	coldAsyncThreads := flag.String("cold.async-threads", getenv("COLD_ASYNC_THREADS", "8"), "cold DuckDB asynchronous I/O threads (1..256)")
	coldReadAhead := flag.String("cold.read-ahead-depth", getenv("COLD_READ_AHEAD_DEPTH", "-1"), "cold DuckDB lookahead: -1 for memory-budgeted automatic, 0 for none")
	tieredStagingDir := flag.String("tiered.staging-dir", getenv("TIERED_STAGING_DIR", ""), "private parent directory for temporary hot input Parquet")
	tieredMaxStagingBytes := flag.String("tiered.max-staging-bytes", getenv("TIERED_MAX_STAGING_BYTES", "17179869184"), "maximum uncompressed JSON-equivalent hot input bytes per combined query")
	coldProfileDir := flag.String("cold.profile-dir", getenv("COLD_PROFILE_DIR", ""), "optional local parent directory for cold Arrow operator profiles and timings")
	latestRemoteIndex := flag.Bool("latest.remote-index", false, "read the snapshot's standalone Parquet index for managed latest lookups")
	if value, ok := os.LookupEnv("LATEST_COLD_INDEX_REMOTE"); ok {
		enabled, parseErr := strconv.ParseBool(value)
		if parseErr != nil {
			log.Fatal("LATEST_COLD_INDEX_REMOTE must be a boolean")
		}
		*latestRemoteIndex = enabled
	}
	coldFrontier := flag.String("cold.frontier", getenv("COLD_FRONTIER", "static"), "cold frontier mode: static or dynamic")
	coldBorder := flag.String("cold.border", getenv("COLD_BORDER", ""), "RFC3339 instant; data before it is served from cold, at or after from hot")
	loaderURL := flag.String("hot-to-cold-loader.url", getenv("HOT_TO_COLD_LOADER_URL", ""), "managed hot to cold loader coordination URL")
	loaderToken := flag.String("hot-to-cold-loader.reader-token", getenv("HOT_TO_COLD_LOADER_READER_TOKEN", ""), "managed read coordination token")
	loaderOwner := flag.String("hot-to-cold-loader.reader-owner", getenv("HOT_TO_COLD_LOADER_READER_OWNER", ""), "unique managed reader owner (pod UID)")
	pelicanKey := flag.String("pelican.key", getenv("PELICAN_KEY_PATH", ""), "PEM key that signs SciTokens for the cold lakehouse")
	rabbitmqURL := flag.String("rabbitmq.url", getenv("RABBITMQ_URL", ""), "rabbitmq url")
	streamHeartbeatDuration := flag.Duration("stream.heartbeat-duration", mustParseDuration(getenv("STREAM_HEARTBEAT_DURATION", "15s")), "stream heartbeat duration")
	appFilterValuesInterval := flag.Duration("filter-values.app-refresh-interval", mustParseDuration(getenv("FILTER_VALUES_APP_REFRESH_INTERVAL", "0s")), "background refresh interval for the rolling 90-day app picker; zero disables")
	flag.Parse()
	if *appFilterValuesInterval < 0 {
		log.Fatal("filter-values.app-refresh-interval must be nonnegative")
	}
	tableIdentity, tableErr := model.NewTableIdentity(*coldNamespace, *coldTableName)
	if tableErr != nil {
		log.Fatal(tableErr)
	}
	compression, err := arrowio.ParseCompression(*arrowCompressionFlag)
	if err != nil {
		log.Fatal(err)
	}

	frontier, err := tiered.ParseFrontier(tiered.FrontierOptions{Mode: *coldFrontier, Lakehouse: *coldLakehouse, Border: *coldBorder, URL: *loaderURL, Token: *loaderToken, Owner: *loaderOwner, Bucket: *influxdbBucket})
	if err != nil {
		log.Fatal(err)
	}

	if *latestRemoteIndex && (frontier.Mode != "dynamic" || *coldLakehouse == "") {
		log.Fatal("latest.remote-index requires a managed cold backend")
	}

	log.Printf("connecting to influxdb at %s", *influxdbURL)
	client := influxdb2.NewClient(*influxdbURL, *influxdbToken)
	defer client.Close()

	// TODO figure out reasonable timeout on potentially large result sets
	client.Options().HTTPClient().Timeout = *influxdbTimeout

	var backend model.Backend = &hot.Backend{
		Client: client,
		Org:    "waggle",
		Bucket: *influxdbBucket,
	}

	// The tiered backend is opt-in. With COLD_LAKEHOUSE unset the service
	// behaves exactly as it always has, so the single-tier path stays the
	// default and its tests keep covering what ships by default.
	if *coldLakehouse != "" {
		if *pelicanKey == "" {
			log.Fatal("cold.lakehouse requires pelican.key")
		}
		ioSettings, err := cold.ParseIOSettings(*coldAsyncThreads, *coldReadAhead)
		if err != nil {
			log.Fatal(err)
		}
		coldBackend, err := cold.NewBackend(*coldLakehouse, *pelicanKey, ioSettings, tableIdentity)
		if err != nil {
			log.Fatalf("cold backend: %s", err)
		}
		defer coldBackend.Close()
		coldBackend.SourceBucket = *influxdbBucket
		// The budget counts uncompressed JSON-equivalent hot rows for one
		// spanning aggregate or head/tail query. The default is 16 GiB.
		stagingByteBudget, parseErr := strconv.ParseInt(*tieredMaxStagingBytes, 10, 64)
		if parseErr != nil || stagingByteBudget < 1 {
			log.Fatal("tiered.max-staging-bytes must be positive")
		}
		coldBackend.ProfileDir, err = cold.NewProfileSession(*coldProfileDir)
		if err != nil {
			log.Fatalf("cold profile directory: %s", err)
		}
		if coldBackend.ProfileDir != "" {
			log.Printf("cold query profiling enabled in %s", coldBackend.ProfileDir)
		}
		if frontier.Mode == "static" {
			log.Printf("tiered backend: duckdb iceberg_scan on %s, border %s", *coldLakehouse, frontier.Border.Format(time.RFC3339Nano))
		}
		tieredBackend := &tiered.Backend{Hot: backend, Cold: coldBackend, Border: frontier.Border, TieredStagingDir: *tieredStagingDir, TieredMaxStagingBytes: stagingByteBudget}
		if frontier.Mode == "dynamic" {
			if *latestRemoteIndex {
				coldBackend.EnableLatestIndex()
			}
			tieredBackend.Coordinator = &tiered.Coordinator{Table: tableIdentity, URL: *loaderURL, Token: *loaderToken, Owner: *loaderOwner,
				Bucket: *influxdbBucket, Lakehouse: *coldLakehouse, ObserveRenewal: httpapi.ObserveReadRenewal}
			log.Printf("dynamic tiered routing enabled; table=%s.%s; frontier and snapshot pinned per request", tableIdentity.Namespace(), tableIdentity.Name())
		}
		backend = tieredBackend
	}

	// create query service
	metricFrontier := frontier.Mode
	if *coldLakehouse == "" {
		metricFrontier = "hot"
	}
	httpapi.ConfigureMetrics(metricFrontier, string(compression))
	querySvc := httpapi.NewService(&httpapi.ServiceConfig{Backend: backend, ArrowCompression: compression})
	querySvc.StartAppFilterValuesCache(context.Background(), *appFilterValuesInterval)

	// create stream service
	streamSvc := &httpapi.StreamService{
		RabbitMQURL:       *rabbitmqURL,
		HeartbeatDuration: *streamHeartbeatDuration,
	}

	// handle http requests
	http.Handle("/", http.RedirectHandler("https://sagecontinuum.org/docs/tutorials/accessing-data", http.StatusTemporaryRedirect))
	http.Handle("/metrics", promhttp.Handler())
	http.Handle("/api/v1/query", querySvc)
	http.HandleFunc("/api/v1/filter-values", querySvc.ServeFilterValues)
	http.Handle("/api/v0/stream", streamSvc)

	// start http server
	log.Printf("service listening on %s", *addr)
	if err := http.ListenAndServe(*addr, nil); err != nil {
		log.Fatal(err)
	}
}

// getenv returns the environment value, including an explicit empty value.
// fallback is used only when the variable is unset.
func getenv(key string, fallback string) string {
	if s, ok := os.LookupEnv(key); ok {
		return s
	}
	return fallback
}

// mustParseDuration parses a Go duration and stops the process on invalid syntax.
func mustParseDuration(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		panic(err)
	}
	return d
}
