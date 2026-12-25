package rhexporter

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// stubTraces is a hand-rolled inner exporter.Traces whose ConsumeTraces (and
// optionally Shutdown) behavior is controlled by the test.
type stubTraces struct {
	exporter.Traces // embedded nil: only overridden methods may be called
	consume         func(context.Context, ptrace.Traces) error
	shutdown        func(context.Context) error
}

func (s *stubTraces) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	return s.consume(ctx, td)
}

func (s *stubTraces) Shutdown(ctx context.Context) error {
	if s.shutdown != nil {
		return s.shutdown(ctx)
	}
	return s.Traces.Shutdown(ctx)
}

// newObservedTelemetry returns a telemetry wired to a manual metrics reader
// plus the reader, so tests can assert on the drop counters.
func newObservedTelemetry(t *testing.T) (*telemetry, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	ts := componenttest.NewNopTelemetrySettings()
	ts.MeterProvider = mp
	tel, err := newTelemetry(ts)
	require.NoError(t, err)
	return tel, reader
}

// droppedForReason sums the drop counters for the given reason.
func droppedForReason(t *testing.T, reader *sdkmetric.ManualReader, reason string) (batches, spans int64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	want := attribute.String("reason", reason)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			data, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range data.DataPoints {
				for _, a := range dp.Attributes.ToSlice() {
					if a.Key == "reason" && a.Value == want.Value {
						switch m.Name {
						case droppedBatchesMetric:
							batches = dp.Value
						case droppedSpansMetric:
							spans = dp.Value
						}
					}
				}
			}
		}
	}
	return batches, spans
}

func TestWrapperSwallowsQueueFullAndCountsDrop(t *testing.T) {
	tel, reader := newObservedTelemetry(t)
	td := testTracesN(3) // multi-span: catches batch-vs-span count mix-ups
	innerErr := fmt.Errorf("wrap: %w", exporterhelper.ErrQueueIsFull)
	inner := &stubTraces{consume: func(context.Context, ptrace.Traces) error { return innerErr }}
	w := newQueueFullWrapper(inner, zap.NewNop(), tel)

	require.NoError(t, w.ConsumeTraces(context.Background(), td))

	batches, spans := droppedForReason(t, reader, "queue_full")
	require.Equal(t, int64(1), batches, "queue_full drop batch counter")
	require.Equal(t, int64(3), spans, "queue_full drop span counter")
}

func TestWrapperPassesPlainErrorThrough(t *testing.T) {
	tel, reader := newObservedTelemetry(t)
	plainErr := errors.New("boom")
	inner := &stubTraces{consume: func(context.Context, ptrace.Traces) error { return plainErr }}
	w := newQueueFullWrapper(inner, zap.NewNop(), tel)

	err := w.ConsumeTraces(context.Background(), testTraces())
	require.ErrorIs(t, err, plainErr)

	batches, _ := droppedForReason(t, reader, "queue_full")
	require.Zero(t, batches, "no drop must be counted for non-queue errors")
}

func TestWrapperPassesSuccessThrough(t *testing.T) {
	tel, _ := newObservedTelemetry(t)
	inner := &stubTraces{consume: func(context.Context, ptrace.Traces) error { return nil }}
	w := newQueueFullWrapper(inner, zap.NewNop(), tel)
	require.NoError(t, w.ConsumeTraces(context.Background(), testTraces()))
}

func TestWrapperShutdownErrorPassesThrough(t *testing.T) {
	tel, _ := newObservedTelemetry(t)
	shutdownErr := errors.New("shutdown boom")
	inner := &stubTraces{
		consume:  func(context.Context, ptrace.Traces) error { return nil },
		shutdown: func(context.Context) error { return shutdownErr },
	}
	w := newQueueFullWrapper(inner, zap.NewNop(), tel)
	require.ErrorIs(t, w.Shutdown(context.Background()), shutdownErr)
}

func TestWrapperRateLimitsQueueFullWarnLog(t *testing.T) {
	tel, _ := newObservedTelemetry(t)
	core, logs := observer.New(zapcore.WarnLevel)
	logger := zap.New(core)
	inner := &stubTraces{
		consume: func(context.Context, ptrace.Traces) error {
			return exporterhelper.ErrQueueIsFull
		},
	}
	w := newQueueFullWrapper(inner, logger, tel)

	for i := 0; i < 5; i++ {
		require.NoError(t, w.ConsumeTraces(context.Background(), testTraces()))
	}
	// Five queue-full drops within the rate-limit window, but only one warn.
	require.Equal(t, 1, logs.FilterLevelExact(zapcore.WarnLevel).Len(),
		"queue-full warn must be rate limited to once per minute")
	require.Contains(t, logs.All()[0].Message, "queue")
}

// TestQueueFullErrorIsSwallowedEndToEnd is the fan-out isolation scenario:
// tiny queue, no flush (10 m timeout), a single consumer. The queue fills
// because the byte-sizer batcher holds enqueued items pending flush —
// capacity is not released until a flush occurs. Once the queue is full,
// ConsumeTraces must return nil (not ErrQueueIsFull) and the drop must be
// counted, so the Collector's fan-out never sees the rh-exporter's
// backpressure.
func TestQueueFullErrorIsSwallowedEndToEnd(t *testing.T) {
	// Tiny queue, one consumer, non-blocking overflow. The queue fills after
	// a handful of batches because the batcher holds them pending the 10 m
	// flush_timeout — this premise depends on the batch config staying
	// present; removing it would let items flush through and never fill.
	// Keep the batch block in newTestExporterConfig for this test.
	dcfg := newTestExporterConfig(t, "10m")
	dcfg.QueueConfig.Get().QueueSize = 4096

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

	// Pump until the queue is full (observable via the queue_full drop
	// counter) and verify the swallowed error looks like success to callers.
	deadline := time.Now().Add(10 * time.Second)
	for {
		require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()),
			"queue-full must be swallowed, not surfaced")
		batches, spans := droppedForReason(t, reader, "queue_full")
		if batches > 0 && spans > 0 {
			return // queue filled and drop was counted
		}
		if time.Now().After(deadline) {
			t.Fatal("queue never filled within 10s of pumping")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestQueueFullFilterLoggerDropsOnlyQueueFullRefusals pins the filter's
// selectivity: the helper's per-refusal error log is dropped exactly when
// its error is a full queue; the same message with any other error, and any
// other message, pass through untouched.
func TestQueueFullFilterLoggerDropsOnlyQueueFullRefusals(t *testing.T) {
	core, logs := observer.New(zapcore.ErrorLevel)
	logger := newQueueFullFilterLogger(zap.New(core))

	logger.Error(rejectingDataMsg, zap.Error(exporterhelper.ErrQueueIsFull))
	logger.Error(rejectingDataMsg, zap.Error(errors.New("payload too large")))
	logger.Error("some other failure", zap.Error(exporterhelper.ErrQueueIsFull))

	entries := logs.TakeAll()
	require.Len(t, entries, 2, "only the queue-full refusal is filtered")
	require.Equal(t, rejectingDataMsg, entries[0].Message)
	require.Equal(t, "some other failure", entries[1].Message)
}

func TestQueueFullFilterPreservesSinkRoutingAndHooks(t *testing.T) {
	info, infoLogs := observer.New(zap.LevelEnablerFunc(func(level zapcore.Level) bool { return level == zap.InfoLevel }))
	failures, errorLogs := observer.New(zap.ErrorLevel)
	var hooked []string
	logger := newQueueFullFilterLogger(zap.New(zapcore.NewTee(info, failures), zap.Hooks(func(e zapcore.Entry) error {
		hooked = append(hooked, e.Message)
		return nil
	})))

	logger.Info("starting")
	logger.Error(rejectingDataMsg, zap.Error(exporterhelper.ErrQueueIsFull))
	logger.Error(rejectingDataMsg, zap.Error(errors.New("other failure")))

	require.Equal(t, []string{"starting", rejectingDataMsg}, hooked)
	require.Len(t, infoLogs.All(), 1)
	require.Equal(t, "starting", infoLogs.All()[0].Message)
	require.Len(t, errorLogs.All(), 1)
	require.Equal(t, "other failure", errorLogs.All()[0].ContextMap()["error"])
}

// TestQueueFullDoesNotFloodHelperLogs runs the real exporterhelper with a
// tiny queue and an observed logger: once the queue saturates, the helper's
// own "Exporting failed. Rejecting data." error log must not appear (it is
// unbounded — one entry per refused batch), while the wrapper's
// rate-limited warn stays visible exactly once per interval.
func TestQueueFullDoesNotFloodHelperLogs(t *testing.T) {
	dcfg := newTestExporterConfig(t, "10m")
	dcfg.QueueConfig.Get().QueueSize = 4096

	core, logs := observer.New(zapcore.WarnLevel)
	set := exportertest.NewNopSettings(Type)
	set.Logger = zap.New(core)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	set.MeterProvider = mp

	auth := mockUpload(t, dcfg)
	exp, err := newTracesExporter(context.Background(), set, dcfg, auth)
	require.NoError(t, err)
	require.NoError(t, exp.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

	// Pump well past saturation so many refusals are logged by the helper.
	saturated := false
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; i < 2000; i++ {
		require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()),
			"queue-full must be swallowed, not surfaced")
		if i%50 == 0 {
			batches, _ := droppedForReason(t, reader, "queue_full")
			if batches > 0 {
				saturated = true
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("queue never filled within 10s of pumping")
			}
		}
	}
	require.True(t, saturated, "queue must saturate for the log-flood assertion")

	// Keep pumping after saturation: every refusal is another helper-side
	// "Exporting failed. Rejecting data." candidate.
	for i := 0; i < 500; i++ {
		require.NoError(t, exp.ConsumeTraces(context.Background(), testTraces()))
	}

	require.Zero(t, logs.FilterLevelExact(zapcore.ErrorLevel).Len(),
		"the helper's per-refusal error log must be filtered for full queues")

	warns := logs.FilterLevelExact(zapcore.WarnLevel).
		FilterMessageSnippet("queue full")
	require.Equal(t, 1, warns.Len(),
		"the wrapper's queue-full warn must appear exactly once (rate limited)")
}

// TestQueueFullFilterPreservesSamplerAndLoggerName pins the WrapCore-based
// filter against regressions that bypass the wrapped core's Check: a named,
// sampled logger must keep both its name and its sampling for unrelated
// errors (here: first=1, thereafter=0, so repeats of a message are dropped
// within the tick), while queue-full refusals stay filtered.
func TestQueueFullFilterPreservesSamplerAndLoggerName(t *testing.T) {
	core, logs := observer.New(zapcore.ErrorLevel)
	sampled := zap.New(zapcore.NewSamplerWithOptions(core, time.Second, 1, 0)).
		Named("collector")
	filtered := newQueueFullFilterLogger(sampled)

	otherErr := errors.New("payload too large")
	for i := 0; i < 10; i++ {
		filtered.Error(rejectingDataMsg, zap.Error(otherErr))
		filtered.Error(rejectingDataMsg, zap.Error(exporterhelper.ErrQueueIsFull))
	}

	entries := logs.TakeAll()
	require.Len(t, entries, 1,
		"identical non-queue errors must stay sampled (one entry), queue-full refusals dropped")
	require.Equal(t, "collector", entries[0].LoggerName,
		"the logger name must survive wrapping")
}
