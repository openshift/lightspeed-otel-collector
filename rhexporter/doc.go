// Package rhexporter implements an OpenTelemetry Collector exporter
// that batches and packages Agentic traces in the Dataverse wire format —
// one OTLP JSON trace batch per gzip TAR member — replacing the FileExporter
// spool and Python sidecar uploader (OLS-4493 design).
//
// The exporter posts each archive to ingress. It reads the cluster ID and
// registry credential lazily through the Kubernetes API. An ingress 401
// invalidates the credential; subsequent attempts refresh it at most once
// per refreshInterval without re-reading the cluster ID.
//
// Oversized archives and upload failures that cannot succeed on retry
// (for example, a rejected credential) are marked do-not-retry, so
// exporterhelper reports them as send failures rather than successes and
// never retries them. Queue
// refusals are reported as success (nil) to keep the failure contained to
// this exporter; the rh-exporter dropped_batches and dropped_spans counters
// count both drop kinds.
package rhexporter
