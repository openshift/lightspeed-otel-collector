package rhexporter

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// newTestExporterConfig builds a Config via confmap so queue/batch internals
// (internal sizer types) are set exactly like real config loading does.
func newTestExporterConfig(t *testing.T, flushTimeout string) *Config {
	t.Helper()
	raw := map[string]any{
		"endpoint":            "https://ingress.example.invalid/upload",
		"service_id":          "ols",
		"archive_path_prefix": "agentic-v1/",
		"sending_queue": map[string]any{
			"sizer":             "bytes",
			"queue_size":        1024 * 1024,
			"num_consumers":     1,
			"block_on_overflow": false,
			"batch": map[string]any{
				"sizer":         "bytes",
				"min_size":      64 * 1024 * 1024, // unreachable: flush must come from timeout
				"flush_timeout": flushTimeout,
			},
		},
	}
	cm := confmap.NewFromStringMap(raw)
	cfg := createDefaultConfig().(*Config)
	if err := cm.Unmarshal(cfg); err != nil {
		t.Fatalf("unmarshal test config: %v", err)
	}
	return cfg
}

func mockUpload(t *testing.T, cfg *Config) *credentialSource {
	t.Helper()
	api := credentialFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == versionPath {
			_, _ = w.Write([]byte(`{"spec":{"clusterID":"test"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{".dockerconfigjson":"eyJhdXRocyI6eyJjbG91ZC5vcGVuc2hpZnQuY29tIjp7ImF1dGgiOiJmaXh0dXJlIn19fQ=="}}`))
	})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }))
	t.Cleanup(srv.Close)
	cfg.Endpoint = srv.URL
	cfg.TLS.CAFile = filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(cfg.TLS.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600))
	return api
}

func newObservedLogger() (*zap.Logger, *observer.ObservedLogs) {
	core, logs := observer.New(zapcore.InfoLevel)
	return zap.New(core), logs
}

// uploadedCount returns how many "Uploaded Agentic trace batch" log
// entries were recorded so far.
func uploadedCount(logs *observer.ObservedLogs) int {
	return logs.FilterMessage("Uploaded Agentic trace batch").Len()
}

// metricByName sums an int64 counter metric by name across all data points.
func metricByName(t *testing.T, reader *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if data, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range data.DataPoints {
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

// fakeCredentials is a credentialProvider stub for exporter-level tests.
type fakeCredentials struct {
	err   error
	got   []credentials
	inval []credentials
}

func (f *fakeCredentials) get(context.Context) (credentials, error) { return credentials{}, f.err }
func (f *fakeCredentials) invalidate(c credentials)                 { f.inval = append(f.inval, c) }
func (f *fakeCredentials) close()                                   {}

func TestCredentialFailureLogsRateLimitedThroughExporterhelper(t *testing.T) {
	cfg := newTestExporterConfig(t, "1m")
	cfg.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
	cfg.TLS.CAFile = ""
	a := &fakeCredentials{err: consumererror.NewPermanent(errors.New("pull-secret: missing cloud.openshift.com auth"))}
	set := exportertest.NewNopSettings(Type)
	logger, logs := newObservedLogger()
	set.Logger = logger
	exp, err := newTracesExporter(t.Context(), set, cfg, a)
	require.NoError(t, err)
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
	defer func() { _ = exp.Shutdown(context.Background()) }()
	for range 3 {
		require.True(t, consumererror.IsPermanent(exp.ConsumeTraces(t.Context(), testTraces())))
	}
	require.Equal(t, 1, logs.FilterMessage("Agentic trace batch upload failed").Len())
	require.Zero(t, logs.FilterMessageSnippet("Exporting failed.").Len())
}

func TestConsumeTracesPackages(t *testing.T) {
	logger, logs := newObservedLogger()
	dcfg := newTestExporterConfig(t, "1m")
	auth := mockUpload(t, dcfg)
	client, err := dcfg.ToClient(context.Background(), nil, exportertest.NewNopSettings(Type).TelemetrySettings)
	require.NoError(t, err)
	e := &rhExporter{
		auth: auth, client: client,
		config:    dcfg,
		logger:    logger,
		telemetry: newNopTelemetry(),
	}

	require.NoError(t, e.consumeTraces(context.Background(), testTraces()))

	entries := logs.FilterMessage("Uploaded Agentic trace batch").TakeAll()
	require.Len(t, entries, 1, "one packaged-batch log per flushed batch")
	fields := entries[0].ContextMap()
	require.Equal(t, int64(1), fields["spans"], "span count in the log")
	require.Contains(t, fields["archive_member"], "agentic-v1/traces-")
	require.Greater(t, fields["payload_bytes"], int64(0), "payload size in the log")
}

func TestConsumeTracesDropsOversizedWithoutRetry(t *testing.T) {
	tel, reader := newObservedTelemetry(t)
	dcfg := newTestExporterConfig(t, "1m")
	dcfg.MaxPayloadSize = 16 // smaller than any real payload

	e := &rhExporter{
		config:    dcfg,
		logger:    zap.NewNop(),
		telemetry: tel,
	}

	// Oversized batches are permanent errors: no retry, and exporterhelper
	// counts them as send failures rather than successes.
	err := e.consumeTraces(context.Background(), testTraces())
	require.Error(t, err, "oversized batches must be surfaced as permanent errors")
	require.True(t, consumererror.IsPermanent(err), "oversized batches must be permanent")

	batches, spans := droppedForReason(t, reader, "permanent_error")
	require.Equal(t, int64(1), batches, "permanent-error drop batch counter")
	require.Equal(t, int64(1), spans, "permanent-error drop span counter")
}

// TestOversizedBatchNotCountedAsSent runs the real exporterhelper path
// (queue and retry disabled so the first ConsumeTraces is synchronous) and
// asserts the standard counters: an oversized batch counts as send FAILED
// spans, not sent spans, while the custom drop counter also fires.
func TestOversizedBatchNotCountedAsSent(t *testing.T) {
	dcfg := newTestExporterConfig(t, "1m")
	dcfg.MaxPayloadSize = 16
	dcfg.RetryConfig.Enabled = false
	dcfg.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	set := exportertest.NewNopSettings(Type)
	set.MeterProvider = mp

	auth := mockUpload(t, dcfg)
	exp, err := newTracesExporter(context.Background(), set, dcfg, auth)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	err = exp.ConsumeTraces(context.Background(), testTraces())
	require.Error(t, err, "the permanent error surfaces to the caller")
	require.True(t, consumererror.IsPermanent(err))

	require.Equal(t, int64(0), metricByName(t, reader, "otelcol_exporter_sent_spans"),
		"oversized batch must not count as sent spans")
	require.Equal(t, int64(1), metricByName(t, reader, "otelcol_exporter_send_failed_spans"),
		"oversized batch must count as failed spans")
	batches, _ := droppedForReason(t, reader, "permanent_error")
	require.Equal(t, int64(1), batches, "custom drop counter must also fire")
}

// TestQueueFlushTimeoutCoversQuietClusters is the OLS-5032 core scenario:
// with volume far below min_size, the queue's flush_timeout must still
// produce a packaged batch. This also proves explicit `batch:` config
// activates queue batching without the exporterhelper feature gate.
func TestQueueFlushTimeoutCoversQuietClusters(t *testing.T) {
	dcfg := newTestExporterConfig(t, "300ms")

	logger, logs := newObservedLogger()
	set := exportertest.NewNopSettings(Type)
	set.Logger = logger
	auth := mockUpload(t, dcfg)
	exp, err := newTracesExporter(context.Background(), set, dcfg, auth)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()))

	require.Eventually(t, func() bool { return uploadedCount(logs) >= 1 },
		5*time.Second, 25*time.Millisecond,
		"no batch uploaded within 5s — flush_timeout did not cover the quiet-cluster case")
}

func TestShutdownDrainsQueuedBatch(t *testing.T) {
	// Long flush timeout: the batch must be packaged by the shutdown drain,
	// not by a timeout.
	dcfg := newTestExporterConfig(t, "10m")

	logger, logs := newObservedLogger()
	set := exportertest.NewNopSettings(Type)
	set.Logger = logger
	auth := mockUpload(t, dcfg)
	exp, err := newTracesExporter(context.Background(), set, dcfg, auth)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()))
	require.NoError(t, exp.Shutdown(context.Background()))

	require.Eventually(t, func() bool { return uploadedCount(logs) >= 1 },
		5*time.Second, 25*time.Millisecond,
		"no batch uploaded within 5s — shutdown did not drain the queued batch")
}

func TestConsumeAfterShutdownIsDropped(t *testing.T) {
	dcfg := newTestExporterConfig(t, "10m")

	logger, logs := newObservedLogger()
	set := exportertest.NewNopSettings(Type)
	set.Logger = logger
	auth := mockUpload(t, dcfg)
	exp, err := newTracesExporter(context.Background(), set, dcfg, auth)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, exp.Shutdown(context.Background()))

	// NOTE: exporterhelper v0.159.0's memory queue has no stopped-check in
	// Offer, so ConsumeTraces after Shutdown returns nil and silently drops
	// the batch (nothing packaged, nothing left to drain). In the running
	// service the pipeline is torn down before exporters, so this is
	// unreachable in production; we pin the framework behavior so an upgrade
	// that starts returning an error (or, worse, packaging) is noticed.
	require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()),
		"ConsumeTraces after Shutdown must stay nil (framework drops silently)")

	// Give a would-be background consumer time to misbehave, then assert
	// nothing was packaged.
	time.Sleep(250 * time.Millisecond)
	require.Zero(t, uploadedCount(logs), "nothing must be packaged after Shutdown")
}

// TestStandardHelperMetricsStillFlow is a smoke check that the exporter
// built through exporterhelper reports the standard sent-spans metric for
// a successfully packaged batch (spec rule 25).
func TestStandardHelperMetricsStillFlow(t *testing.T) {
	dcfg := newTestExporterConfig(t, "1m")
	// Disable queue and retry so the first ConsumeTraces runs synchronously.
	dcfg.RetryConfig.Enabled = false
	dcfg.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	set := exportertest.NewNopSettings(Type)
	set.MeterProvider = mp

	auth := mockUpload(t, dcfg)
	exp, err := newTracesExporter(context.Background(), set, dcfg, auth)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()))
	require.Equal(t, int64(1), metricByName(t, reader, "otelcol_exporter_sent_spans"),
		"spec rule 25: the helper's sent-span metric must flow")
}
