package rhexporter

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

// Marks failures already covered by the exporter's rate-limited credential log.
type credentialError struct{ error }

func (e *credentialError) Unwrap() error { return e.error }

type rhExporter struct {
	config            *Config
	auth              *credentialSource
	client            *http.Client
	warnMu            sync.Mutex
	lastCredentialLog time.Time
	logger            *zap.Logger
	telemetry         *telemetry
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
	credentialFailure := err != nil
	var id string
	if err == nil {
		id, err = postArchive(ctx, e.client, e.config, creds, payload)
		var status *ingressError
		if errors.As(err, &status) && status.status == http.StatusUnauthorized {
			e.auth.invalidate(creds)
		}
	}
	if err != nil {
		permanent := consumererror.IsPermanent(err)
		if permanent {
			e.telemetry.recordDroppedBatch(ctx, "permanent_error", td.SpanCount())
		}
		if !credentialFailure || e.allowCredentialLog() {
			log := e.logger.Warn
			if permanent {
				log = e.logger.Error
			}
			log("Agentic trace batch upload failed", zap.String("archive_member", name), zap.Error(err))
		}
		if credentialFailure {
			return &credentialError{err}
		}
		return err
	}
	fields := []zap.Field{zap.String("archive_member", name), zap.Int("spans", td.SpanCount()), zap.Int("payload_bytes", size), zap.Duration("duration", time.Since(start))}
	if id != "" {
		fields = append(fields, zap.String("request_id", id))
	}
	e.logger.Info("Uploaded Agentic trace batch", fields...)
	return nil
}

func (e *rhExporter) allowCredentialLog() bool {
	e.warnMu.Lock()
	defer e.warnMu.Unlock()
	if time.Since(e.lastCredentialLog) < time.Minute {
		return false
	}
	e.lastCredentialLog = time.Now()
	return true
}
