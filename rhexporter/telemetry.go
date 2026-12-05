package rhexporter

import (
	"context"
	"fmt"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

const (
	meterScope = "github.com/openshift/lightspeed-otel-collector/rhexporter"

	droppedBatchesMetric = "otelcol_rh_exporter_dropped_batches"
	droppedSpansMetric   = "otelcol_rh_exporter_dropped_spans"
)

// counterSpec declares one telemetry counter and, once newTelemetry has
// run, holds the created instrument.
type counterSpec struct {
	name    string
	desc    string
	counter metric.Int64Counter
}

var counterSpecs = []counterSpec{
	{name: droppedBatchesMetric, desc: "Trace batches dropped by the rh-exporter"},
	{name: droppedSpansMetric, desc: "Spans in batches dropped by the rh-exporter"},
}

// telemetry holds the exporter's metric instruments, keyed by instrument
// name. A struct (rather than the bare map) leaves room for non-counter
// instruments later.
type telemetry struct {
	counters map[string]counterSpec
}

func newTelemetry(ts component.TelemetrySettings) (*telemetry, error) {
	return newTelemetryForMeter(ts.MeterProvider.Meter(meterScope))
}

// newTelemetryForMeter creates one instrument per counterSpec. The
// package-level counterSpecs table is a template: each spec is copied
// into the map before its counter is bound, so instances built on
// different MeterProviders — including the test nop provider — never
// mutate the shared declarations.
func newTelemetryForMeter(meter metric.Meter) (*telemetry, error) {
	t := &telemetry{counters: make(map[string]counterSpec, len(counterSpecs))}
	for _, spec := range counterSpecs {
		counter, err := meter.Int64Counter(spec.name, metric.WithDescription(spec.desc))
		if err != nil {
			return nil, fmt.Errorf("creating counter %s: %w", spec.name, err)
		}
		spec.counter = counter
		t.counters[spec.name] = spec
	}
	return t, nil
}

func (t *telemetry) recordDroppedBatch(ctx context.Context, reason string, spanCount int) {
	// Use a detached context so drops during shutdown drain are still counted.
	ctx = context.WithoutCancel(ctx)
	opts := metric.WithAttributes(attribute.String("reason", reason))
	t.counters[droppedBatchesMetric].counter.Add(ctx, 1, opts)
	t.counters[droppedSpansMetric].counter.Add(ctx, int64(spanCount), opts)
}

// newNopTelemetry is used by tests that do not assert on metrics.
func newNopTelemetry() *telemetry {
	t, _ := newTelemetryForMeter(noop.NewMeterProvider().Meter(meterScope))
	return t
}
