package dataverseexporter

import (
	"errors"
	"strings"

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

// Only refusal messages need inspection at Write, when the error field is
// available. Let Zap select the writers for all other messages normally.
func (c queueFullFilterCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if ent.Level == zapcore.ErrorLevel && strings.HasPrefix(ent.Message, rejectingDataMsg) {
		if c.Enabled(ent.Level) {
			return ce.AddCore(ent, c)
		}
		return ce
	}
	return c.Core.Check(ent, ce)
}

func (c queueFullFilterCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	if !hasQueueFullError(fields) {
		// Dispatch through the checked entry: it retains exactly the sinks
		// and hooks selected by the core (and may be nil after sampling).
		if checked := c.Core.Check(ent, nil); checked != nil {
			checked.Write(fields...)
		}
	}
	return nil
}

// hasQueueFullError reports whether the log fields carry the queue-full
// error under the conventional "error" key.
func hasQueueFullError(fields []zapcore.Field) bool {
	for _, f := range fields {
		if f.Key != "error" {
			continue
		}
		if err, ok := f.Interface.(error); ok && errors.Is(err, exporterhelper.ErrQueueIsFull) {
			return true
		}
	}
	return false
}
