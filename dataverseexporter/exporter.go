package dataverseexporter

import (
	"context"
	"errors"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

type dataverseExporter struct {
	config    *Config
	logger    *zap.Logger
	telemetry *telemetry
}

// consumeTraces is the push function, invoked once per flushed queue batch.
//
// Phase A (OLS-5032) builds the Dataverse wire format — the single-element
// OTLP JSON array inside the gzip TAR — and enforces the payload size cap.
// The upload to the ingress API is added by OLS-5033.
func (e *dataverseExporter) consumeTraces(ctx context.Context, td ptrace.Traces) error {
	payload, name, err := buildPayload(td, e.config.ArchivePathPrefix, e.config.MaxPayloadSize)
	if err != nil {
		var tooLarge *errPayloadTooLarge
		if errors.As(err, &tooLarge) {
			// Counted drop: retrying identical bytes cannot succeed. Returned
			// as a permanent error so exporterhelper skips retries and counts
			// the spans as send failures, not successes.
			e.logger.Error("dropping oversized trace batch",
				zap.String("member", name), zap.Error(err))
			e.telemetry.recordDroppedBatch(ctx, "permanent_error", td.SpanCount())
			return consumererror.NewPermanent(err)
		}
		return err
	}
	e.logger.Info("packaged trace batch",
		zap.String("member", name),
		zap.Int("spans", td.SpanCount()),
		zap.Int("payload_bytes", payload.Len()))
	return nil
}
