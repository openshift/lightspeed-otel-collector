//go:build e2e

package e2e

// End-to-end tests for the rh exporter (OLS-5033 acceptance criteria).
// They run the real collector image against the rhfakes fixture pod (mock
// Kubernetes API with synthetic credentials, mock ingress) deployed in
// the ephemeral namespace; see rh_helpers_test.go. No real pull-secret or
// production endpoint is involved.

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestRHUploadWireFormat verifies the OLS-5033 upload acceptance
// criterion: a flushed batch is POSTed to the ingress with multipart
// field "file", filename lightspeed-assistant.tgz, part content type
// application/vnd.redhat.ols.periodic+tar, Authorization bearing the
// cloud.openshift.com auth read from the pull-secret, and User-Agent
// carrying the ClusterVersion cluster ID. The single gzip TAR member
// keeps the OLS-5032 packaging shape. HTTP 202 acknowledges the batch
// (request_id logged when present), and credentials are loaded lazily:
// exactly one pull-secret read and one ClusterVersion read.
func TestRHUploadWireFormat(t *testing.T) {
	rhIngressSetMode(t, "202")
	collector := deployRHCollector(t)
	testStart := time.Now().Add(-time.Minute)

	marker := fmt.Sprintf("rh-upload-%d", time.Now().UnixNano())
	sendRHTraceBatch(t, collector.otlpAddr, marker)

	pollUntil(t, pollTimeout, 2*time.Second,
		fmt.Sprintf("upload of batch %q", marker), func() bool {
			return len(rhIngressRequestsForMarker(t, marker)) >= 1
		})
	uploads := rhIngressRequestsForMarker(t, marker)
	if len(uploads) != 1 {
		t.Fatalf("batch %q uploaded %d times, want exactly 1", marker, len(uploads))
	}
	assertRHUpload(t, uploads[0], "synthetic-auth-1", marker)

	// Success is logged with the ingress request_id (the fake always
	// returns one with a 202).
	pollUntil(t, pollTimeout, 2*time.Second, "success log with request_id", func() bool {
		logs := collector.logsSince(t, testStart)
		return strings.Contains(logs, "Uploaded Agentic trace batch") && strings.Contains(logs, "request_id")
	})

	// Lazy credential load: one pull-secret read, one ClusterVersion read.
	secrets, versions := rhAPIReadCounts(t)
	if secrets != 1 {
		t.Errorf("pull-secret reads = %d, want 1 (lazy load, then cached)", secrets)
	}
	if versions != 1 {
		t.Errorf("clusterversion reads = %d, want 1 (cached after first success)", versions)
	}
}

// TestRHUnauthorizedRefreshesCredential verifies the 401-then-re-read
// criterion: when the ingress rejects the cached registry auth with 401,
// the exporter re-reads the pull-secret (only the auth — the cluster ID
// is NOT re-read) and the same batch is then delivered with the rotated
// credential.
func TestRHUnauthorizedRefreshesCredential(t *testing.T) {
	rhIngressSetMode(t, "202")
	collector := deployRHCollector(t)

	// Warm the credential cache with the initial auth value.
	warmMarker := fmt.Sprintf("rh-warm-%d", time.Now().UnixNano())
	sendRHTraceBatch(t, collector.otlpAddr, warmMarker)
	pollUntil(t, pollTimeout, 2*time.Second,
		fmt.Sprintf("warm-up upload of %q", warmMarker), func() bool {
			return len(rhIngressRequestsForMarker(t, warmMarker)) >= 1
		})
	secretsBefore, versionsBefore := rhAPIReadCounts(t)

	// Rotate the registry auth on the API side and make the ingress
	// reject any bearer other than the current value: the cached
	// (old) auth gets exactly one 401, the refreshed one is accepted.
	rhSetRegistryAuth(t, "synthetic-auth-2")
	rhIngressSetMode(t, "401-stale")

	marker := fmt.Sprintf("rh-401-%d", time.Now().UnixNano())
	sendRHTraceBatch(t, collector.otlpAddr, marker)

	pollUntil(t, pollTimeout, 2*time.Second,
		fmt.Sprintf("delivery of batch %q after credential refresh", marker), func() bool {
			for _, req := range rhIngressRequestsForMarker(t, marker) {
				if req.Status == http.StatusAccepted {
					return true
				}
			}
			return false
		})

	requests := rhIngressRequestsForMarker(t, marker)
	if len(requests) != 2 {
		t.Fatalf("batch %q saw %d requests, want exactly 2 (one 401, one 202)", marker, len(requests))
	}
	if requests[0].Status != http.StatusUnauthorized || requests[0].Bearer != "synthetic-auth-1" {
		t.Errorf("first request = status %d bearer %q, want 401 with the stale auth", requests[0].Status, requests[0].Bearer)
	}
	if requests[1].Status != http.StatusAccepted || requests[1].Bearer != "synthetic-auth-2" {
		t.Errorf("second request = status %d bearer %q, want 202 with the refreshed auth", requests[1].Status, requests[1].Bearer)
	}

	// Only the auth was re-read; the cluster ID stayed cached.
	secretsAfter, versionsAfter := rhAPIReadCounts(t)
	if secretsAfter != secretsBefore+1 {
		t.Errorf("pull-secret reads after 401 = %d (was %d), want exactly one re-read", secretsAfter, secretsBefore)
	}
	if versionsAfter != versionsBefore {
		t.Errorf("clusterversion reads changed after 401: %d -> %d, want no re-read", versionsBefore, versionsAfter)
	}
}

// TestRHPermanentDropIsCounted verifies the permanent-error criterion:
// an ingress 403 drops the batch after exactly one attempt (no retries),
// the drop is visible in the collector logs, and a later batch still
// uploads once the ingress recovers.
func TestRHPermanentDropIsCounted(t *testing.T) {
	rhIngressSetMode(t, "403")
	collector := deployRHCollector(t)
	testStart := time.Now().Add(-time.Minute)

	marker := fmt.Sprintf("rh-drop403-%d", time.Now().UnixNano())
	sendRHTraceBatch(t, collector.otlpAddr, marker)

	// The single attempt must arrive (flush_timeout) ...
	pollUntil(t, pollTimeout, 2*time.Second,
		fmt.Sprintf("the single 403 attempt for batch %q", marker), func() bool {
			return len(rhIngressRequestsForMarker(t, marker)) >= 1
		})

	// ... the drop must be logged at error level ...
	pollUntil(t, pollTimeout, 2*time.Second,
		fmt.Sprintf("permanent-drop log for batch %q", marker), func() bool {
			logs, err := collector.logsSinceErr(testStart)
			return err == nil && strings.Contains(logs, "Agentic trace batch upload failed")
		})

	// ... and no retries follow: the attempt count stays at exactly one
	// well past several retry intervals (initial_interval is 1s).
	time.Sleep(15 * time.Second)
	requests := rhIngressRequestsForMarker(t, marker)
	if len(requests) != 1 {
		t.Fatalf("batch %q saw %d attempts, want exactly 1 (403 is permanent: no retries)", marker, len(requests))
	}
	if requests[0].Status != http.StatusForbidden {
		t.Fatalf("recorded attempt status = %d, want 403", requests[0].Status)
	}

	// A later batch succeeds once the ingress recovers.
	rhIngressSetMode(t, "202")
	recoveryMarker := fmt.Sprintf("rh-recover-%d", time.Now().UnixNano())
	sendRHTraceBatch(t, collector.otlpAddr, recoveryMarker)
	pollUntil(t, pollTimeout, 2*time.Second,
		fmt.Sprintf("upload of recovery batch %q", recoveryMarker), func() bool {
			for _, req := range rhIngressRequestsForMarker(t, recoveryMarker) {
				if req.Status == http.StatusAccepted {
					return true
				}
			}
			return false
		})
}

// TestRHQueueFullIsolation verifies the queue-full isolation criterion:
// with a tiny queue and an unresponsive (hanging) ingress, the exporter's
// queue fills and drops batches — but the queue-full condition stays
// inside the exporter: producer-side OTLP exports keep succeeding, and
// the sibling trace backend in the same pipeline receives EVERY span,
// including the ones the rh exporter dropped.
func TestRHQueueFullIsolation(t *testing.T) {
	rhIngressSetMode(t, "hang")
	collector := deployRHCollector(t, func(cfg *rhCollectorConfig) {
		cfg.queueSize = 64 << 10 // 64 KiB
		cfg.minSize = 4 << 10    // 4 KiB (must be <= queue_size)
		cfg.flushTimeout = 10 * time.Minute
		cfg.retryElapsed = 30 * time.Minute
	})
	testStart := time.Now().Add(-time.Minute)

	// Polling the pod logs runs two kubectl invocations per check
	// against the API server; checking every batch would hammer it with
	// thousands of TLS handshakes and eventually trip a timeout, so the
	// check runs every 25th batch and tolerates transient errors (the
	// next poll retries).
	queueFull := func() bool {
		logs, err := collector.logsSinceErr(testStart)
		return err == nil && strings.Contains(logs, "queue full")
	}

	// Pump batches until the queue fills. Every send must succeed —
	// that IS the isolation assertion (a failed send would mean the
	// queue-full error escaped the exporter wrapper).
	//
	// The payload must keep each span's marshaled size below the batch
	// max_size (4 KiB): a larger span is dropped by the batch splitter
	// ("one span size is greater than max size, dropping items") without
	// ever occupying queue space, so the queue never fills and the test
	// silently stops testing anything. 2 KiB leaves room for the marker
	// attributes and IDs.
	const batchPayload = 2 << 10
	markers := make([]string, 0, 2000)
	for i := 0; i < 2000; i++ {
		marker := fmt.Sprintf("rh-queue-%d-%04d", time.Now().UnixNano(), i)
		if err := sendRHTraceBatchErr(t, collector.otlpAddr, marker, batchPayload); err != nil {
			t.Fatalf("OTLP export %d failed with the rh queue full — queue-full error escaped the exporter wrapper: %v", i, err)
		}
		markers = append(markers, marker)
		if i%25 == 24 && queueFull() {
			break
		}
		if i%50 == 49 {
			time.Sleep(time.Second)
		}
	}
	if len(markers) == 0 {
		t.Fatal("no batches could be sent")
	}
	if !queueFull() {
		collector.dumpRHDiagnostics(t, testStart)
		t.Fatalf("queue-full warning never appeared after %d batches (%d KiB) against a hanging ingress", len(markers), len(markers)*batchPayload>>10)
	}

	// The queue is full and the ingress hangs: sends must STILL succeed.
	for i := 0; i < 50; i++ {
		marker := fmt.Sprintf("rh-queue-post-%d-%04d", time.Now().UnixNano(), i)
		if err := sendRHTraceBatchErr(t, collector.otlpAddr, marker, batchPayload); err != nil {
			t.Fatalf("OTLP export failed with the rh queue full — producer-side failure: %v", err)
		}
		markers = append(markers, marker)
	}

	// The sibling backend must have received EVERY span, including the
	// ones the rh exporter dropped when its queue refused them. One read
	// per poll; all markers are checked against that snapshot.
	pollUntil(t, pollTimeout, 2*time.Second, "the sibling backend to record every span", func() bool {
		content := rhSiblingContent(t, collector)
		for _, marker := range markers {
			if !strings.Contains(content, marker) {
				return false
			}
		}
		return true
	})
}
