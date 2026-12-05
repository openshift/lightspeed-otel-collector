package rhexporter

import (
	"errors"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// rejectingDataMsg is the error exporterhelper's BaseExporter.Send logs for
// every failed send (exporterhelper@v0.159.0 internal/base_exporter.go).
// For a full queue this fires once per refused batch — unbounded, unlike the
// wrapper's rate-limited warn — so those specific entries are dropped from
// the logger handed to the helper.
const rejectingDataMsg = "Exporting failed. Rejecting data."

// newQueueFullFilterLogger wraps logger for exporterhelper: entries for the
// helper's per-refusal "Exporting failed. Rejecting data." log whose error
// is a full queue are dropped; everything else — including the same message
// with a different error, e.g. an oversized-batch permanent error — passes
// through untouched. WrapCore keeps the logger's own options (name, fields,
// hooks) intact.
func newQueueFullFilterLogger(logger *zap.Logger) *zap.Logger {
	return logger.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return queueFullFilterCore{core}
	}))
}

type queueFullFilterCore struct {
	zapcore.Core
}

func (c queueFullFilterCore) With(fields []zapcore.Field) zapcore.Core {
	return queueFullFilterCore{c.Core.With(fields)}
}

// Inspect helper retry, drop and refusal entries at Write, when the typed error is available.
func (c queueFullFilterCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if strings.HasPrefix(ent.Message, "Exporting failed.") {
		if c.Enabled(ent.Level) {
			return ce.AddCore(ent, c)
		}
		return ce
	}
	return c.Core.Check(ent, ce)
}

func (c queueFullFilterCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	if !suppressHelperError(ent, fields) {
		// Dispatch through the checked entry: it retains exactly the sinks
		// and hooks selected by the core (and may be nil after sampling).
		if checked := c.Core.Check(ent, nil); checked != nil {
			checked.Write(fields...)
		}
	}
	return nil
}

func suppressHelperError(ent zapcore.Entry, fields []zapcore.Field) bool {
	for _, f := range fields {
		if f.Key != "error" {
			continue
		}
		if err, ok := f.Interface.(error); ok {
			var cred *credentialError
			return errors.As(err, &cred) || (ent.Level == zapcore.ErrorLevel && strings.HasPrefix(ent.Message, rejectingDataMsg) && errors.Is(err, exporterhelper.ErrQueueIsFull))
		}
	}
	return false
}

// logThrottle allows an event at most once per interval; safe for
// concurrent use. The queue-full warn and the credential-failure log
// both use it so sustained failure cannot flood the log regardless of
// batch rate.
type logThrottle struct {
	mu       sync.Mutex
	interval time.Duration
	last     time.Time
}

func newLogThrottle(interval time.Duration) logThrottle {
	return logThrottle{interval: interval}
}

// allow reports whether the event may proceed, recording now as the time
// of the last occurrence if it does.
func (l *logThrottle) allow(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.last) < l.interval {
		return false
	}
	l.last = now
	return true
}
