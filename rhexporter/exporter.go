package rhexporter

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

// Marks failures already covered by the exporter's rate-limited credential log.
type credentialError struct{ error }

func (e *credentialError) Unwrap() error { return e.error }

// credentialProvider is the credential surface the exporter consumes.
// *credentialSource is the production implementation; tests substitute
// fakes.
type credentialProvider interface {
	get(ctx context.Context) (credentials, error)
	invalidate(c credentials)
	close()
}

type rhExporter struct {
	config        *Config
	auth          credentialProvider
	client        *http.Client
	credentialLog logThrottle
	logger        *zap.Logger
	telemetry     *telemetry
}

// consumeTraces is the push function, invoked once per flushed queue batch.
// A 401 invalidates the credential for the next exporterhelper attempt.
func (e *rhExporter) consumeTraces(ctx context.Context, td ptrace.Traces) error {
	start := time.Now()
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
	size := payload.Len()
	creds, err := e.auth.get(ctx)
	if err != nil {
		e.reportUploadFailure(ctx, name, err, td.SpanCount(), true)
		return &credentialError{err}
	}
	id, err := postArchive(ctx, e.client, e.config, creds, payload)
	if err != nil {
		var status *ingressError
		if errors.As(err, &status) && status.status == http.StatusUnauthorized {
			e.auth.invalidate(creds)
		}
		e.reportUploadFailure(ctx, name, err, td.SpanCount(), false)
		return err
	}
	fields := []zap.Field{zap.String("archive_member", name), zap.Int("spans", td.SpanCount()), zap.Int("payload_bytes", size), zap.Duration("duration", time.Since(start))}
	if id != "" {
		fields = append(fields, zap.String("request_id", id))
	}
	e.logger.Info("Uploaded Agentic trace batch", fields...)
	return nil
}

// reportUploadFailure counts the batch as dropped when the error will not
// be retried, and emits the upload-failure log — rate-limited while the
// credential fetch keeps failing, so sustained failure cannot flood the
// log regardless of batch rate.
func (e *rhExporter) reportUploadFailure(ctx context.Context, name string, err error, spanCount int, credentialFailure bool) {
	permanent := consumererror.IsPermanent(err)
	if permanent {
		e.telemetry.recordDroppedBatch(ctx, "permanent_error", spanCount)
	}
	if !credentialFailure || e.credentialLog.allow(time.Now()) {
		log := e.logger.Warn
		if permanent {
			log = e.logger.Error
		}
		log("Agentic trace batch upload failed", zap.String("archive_member", name), zap.Error(err))
	}
}

// Minimum spacing between "Agentic trace batch upload failed" log
// lines while the credential fetch keeps failing: one line per interval,
// regardless of batch rate, so sustained failure cannot flood the logs.
const credentialLogInterval = time.Minute
