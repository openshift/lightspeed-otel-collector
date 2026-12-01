// Package dataverseexporter implements an OpenTelemetry Collector exporter
// that batches and packages Agentic traces in the Dataverse wire format —
// one OTLP JSON trace batch per gzip TAR member — replacing the FileExporter
// spool and Python sidecar uploader (OLS-4493 design).
//
// Phase A (OLS-5032): component, configuration, packaging, queue isolation,
// and telemetry. Upload and credentials arrive with OLS-5033.
//
// Oversized archives return a permanent error, so exporterhelper reports
// them as send failures rather than successes and never retries them. Queue
// refusals are reported as success (nil) to keep the failure contained to
// this exporter; the Dataverse dropped_batches and dropped_spans counters
// count both drop kinds.
package dataverseexporter
