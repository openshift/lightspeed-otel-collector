package rhexporter

import (
	"context"
	"fmt"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

func NewFactory() exporter.Factory {
	return exporter.NewFactory(
		Type,
		createDefaultConfig,
		exporter.WithTraces(createTracesExporter, component.StabilityLevelDevelopment),
	)
}

func createTracesExporter(ctx context.Context, set exporter.Settings, cfg component.Config) (exporter.Traces, error) {
	dcfg := cfg.(*Config)
	return newTracesExporter(ctx, set, dcfg, newCredentialSource(dcfg.TLS))
}

// newTracesExporter wires the push function into exporterhelper: stock
// queue, batching, and retry.
func newTracesExporter(ctx context.Context, set exporter.Settings, dcfg *Config, auth credentialProvider) (exporter.Traces, error) {
	tel, err := newTelemetry(set.TelemetrySettings)
	if err != nil {
		return nil, fmt.Errorf("registering telemetry: %w", err)
	}
	e := &rhExporter{
		config:        dcfg,
		auth:          auth,
		credentialLog: newLogThrottle(credentialLogInterval),
		logger:        set.Logger,
		telemetry:     tel,
	}
	inner, err := exporterhelper.NewTraces(ctx, settingsWithFilteredLogger(set), dcfg,
		e.consumeTraces,
		exporterhelper.WithStart(func(ctx context.Context, host component.Host) error {
			client, err := dcfg.ToClient(ctx, host.GetExtensions(), set.TelemetrySettings)
			if err != nil {
				return err
			}
			client.CheckRedirect = noRedirect
			e.client = client
			return nil
		}),
		exporterhelper.WithShutdown(func(context.Context) error {
			auth.close()
			if e.client != nil {
				e.client.CloseIdleConnections()
			}
			return nil
		}),
		exporterhelper.WithTimeout(exporterhelper.TimeoutConfig{Timeout: dcfg.Timeout}),
		exporterhelper.WithRetry(dcfg.RetryConfig),
		exporterhelper.WithQueue(dcfg.QueueConfig),
	)
	if err != nil {
		return nil, err
	}
	// Fan-out isolation: queue-full errors are dropped here instead of
	// surfacing to the receiver, which would make the producer retry and
	// duplicate the batch for every other trace consumer.
	return newQueueFullWrapper(inner, set.Logger, tel), nil
}

// settingsWithFilteredLogger returns a copy of set whose logger drops
// exporterhelper's unbounded per-refusal error log for full queues; the
// queue-full wrapper's own rate-limited warn (emitted through the
// original set.Logger) stays visible.
func settingsWithFilteredLogger(set exporter.Settings) exporter.Settings {
	helper := set
	helper.Logger = newQueueFullFilterLogger(set.Logger)
	return helper
}
