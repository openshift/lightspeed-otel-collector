//go:build e2e

package e2e

// rh-exporter e2e support: the rhfakes fixture pod (mock Kubernetes API,
// mock ingress, sibling OTLP backend — see rhfakes/main.go), synthetic
// in-cluster credentials for the collector under test, and a collector
// deployment whose traces pipeline fans out to the rh exporter and a
// sibling file exporter. No real pull-secret, cluster-wide RBAC, or
// production endpoint is involved: every credential is a fixture value.

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	rhFakesPod     = "rh-fakes"
	rhFakesDir     = "/tmp/rhfakes"
	rhFakesBin     = "/tmp/rhfakes/rhfakes"
	rhFakesAPIPort = 9443
	rhFakesIngPort = 8443

	rhIngressUploadPath = "/api/ingress/v1/upload"
	rhMemberRe          = `^agentic-v1/traces-.*\.json$`

	rhSASecret       = "rh-sa-creds"
	rhIngressCACM    = "rh-ingress-ca"
	rhIngressCAKey   = "tls-ca-bundle.pem"
	rhIngressCAMount = "/etc/rh/ca"

	// The fakes' fixture values; see rhfakes/main.go.
	rhSyntheticClusterID = "rh-e2e-cluster"
	rhSyntheticSAToken   = "synthetic-sa-token"

	rhSiblingDataDir = "/var/lib/lightspeed-data/otel"
)

// --- kubectl plumbing (not present in the shared helpers) ---

// kubectlWithStdin runs kubectl with the given stdin and fails the test
// on error.
func kubectlWithStdin(t *testing.T, stdin io.Reader, args ...string) {
	t.Helper()
	cmd := exec.Command("kubectl", args...)
	cmd.Stdin = stdin
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("kubectl %s: %v\nstderr: %s", strings.Join(args, " "), err, stderr.String())
	}
}

// kubectlApplyNS applies a manifest, optionally namespace-scoped, failing
// the test on error.
func kubectlApplyNS(t *testing.T, ns, manifest string) {
	t.Helper()
	args := []string{"apply", "-f", "-"}
	if ns != "" {
		args = append(args, "-n", ns)
	}
	cmd := exec.Command("kubectl", args...)
	cmd.Stdin = strings.NewReader(manifest)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("kubectl apply: %v\nstderr: %s\nmanifest:\n%s", err, stderr.String(), manifest)
	}
}

// kubectlDeleteBestEffort deletes resources, ignoring errors.
func kubectlDeleteBestEffort(args ...string) {
	_, _ = runKubectl(append([]string{"delete", "--ignore-not-found=true", "--wait=false"}, args...)...)
}

// pollUntil polls cond every interval until it holds or the timeout
// elapses, failing the test with desc on timeout.
func pollUntil(t *testing.T, timeout, interval time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(interval)
	}
	if !cond() {
		t.Fatalf("timed out after %s waiting for %s", timeout, desc)
	}
}

// kubectlQuiet runs kubectl and returns stdout ("" on error) without
// failing the test.
func kubectlQuiet(t *testing.T, args ...string) string {
	t.Helper()
	out, err := runKubectl(args...)
	if err != nil {
		return ""
	}
	return out
}

// indentYAMLBlock indents every line of s for embedding as a YAML block
// scalar.
func indentYAMLBlock(s string, indent int) string {
	pad := strings.Repeat(" ", indent)
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for i, line := range lines {
		lines[i] = pad + line
	}
	return strings.Join(lines, "\n")
}

// --- rhfakes fixture pod (lazy, once per run) ---

// rhFakesTargetArch resolves the GOARCH to build the rhfakes binary for:
// the binary executes on CLUSTER NODES, which may differ from the test
// runner's platform. The RHFAKES_GOARCH override wins.
func rhFakesTargetArch(t *testing.T) string {
	t.Helper()
	if arch := strings.TrimSpace(os.Getenv("RHFAKES_GOARCH")); arch != "" {
		return arch
	}
	out, err := runKubectl("get", "nodes", "-o", "jsonpath={.items[0].status.nodeInfo.architecture}")
	if err != nil {
		t.Fatalf("detecting the cluster node architecture for the rhfakes binary (set RHFAKES_GOARCH to override): %v", err)
	}
	switch arch := strings.TrimSpace(out); arch {
	case "amd64", "arm64", "arm", "s390x", "ppc64le", "riscv64":
		return arch
	case "":
		t.Fatalf("the cluster reported an empty node architecture; set RHFAKES_GOARCH to override")
	default:
		t.Fatalf("cluster node architecture %q has no Go GOARCH mapping; set RHFAKES_GOARCH to override", arch)
	}
	return "" // unreachable
}

// buildRHFakesBinary cross-compiles the rhfakes server for the cluster's
// nodes. GOOS is always linux.
func buildRHFakesBinary(t *testing.T) string {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("go toolchain not available to build the rhfakes binary: %v", err)
	}
	arch := rhFakesTargetArch(t)
	binPath := filepath.Join(t.TempDir(), "rhfakes")
	cmd := exec.Command(goBin, "build", "-o", binPath, "./rhfakes")
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("building rhfakes binary (GOARCH=%s): %v\nstderr: %s", arch, err, stderr.String())
	}
	return binPath
}

var rhFakesState struct {
	mu     sync.Mutex
	ready  bool
	failed error
}

// ensureRHFakes deploys the rhfakes pod exactly once per run. Later
// callers reuse it; if an earlier attempt failed or skipped, they skip
// with the recorded cause. The pod and its service live until the
// ephemeral namespace is deleted (deliberately no per-test cleanup).
func ensureRHFakes(t *testing.T) {
	t.Helper()
	rhFakesState.mu.Lock()
	defer rhFakesState.mu.Unlock()
	if rhFakesState.failed != nil {
		t.Skipf("rhfakes unavailable (earlier setup failed): %v", rhFakesState.failed)
	}
	if rhFakesState.ready {
		return
	}
	// Pessimistic marker: if deployment exits via t.Skip/t.Fatal, later
	// callers see a cause instead of retrying.
	rhFakesState.failed = errors.New("rhfakes deployment skipped or failed — see the first rh-exporter test's output for the cause")
	deployRHFakes(t)
	rhFakesState.ready = true
	rhFakesState.failed = nil
}

// deployRHFakes runs the rhfakes binary inside a pod of the collector
// image (hermetic: no new image dependency) and applies the service, the
// ingress-CA ConfigMap, and the synthetic ServiceAccount Secret. Requires
// a shell in the image; skips (never fails) when the image cannot run sh.
func deployRHFakes(t *testing.T) {
	t.Helper()
	binary := buildRHFakesBinary(t)

	_, err := runKubectl("run", rhFakesPod, "-n", env.Namespace,
		"--image", getCollectorImage(), "--restart", "Never",
		"--labels", "app="+rhFakesPod,
		"--command", "--", "sh", "-c", "sleep infinity")
	if err != nil {
		t.Skipf("cannot run the rhfakes pod from the collector image: %v", err)
	}
	// No per-test cleanup: the pod is shared by every rh-exporter test
	// and lives until the ephemeral namespace is torn down.

	if _, err := runKubectl("wait", "-n", env.Namespace, "--for=condition=Ready",
		"pod/"+rhFakesPod, "--timeout="+pollTimeout.String()); err != nil {
		podState, _ := runKubectl("get", "pod", rhFakesPod, "-n", env.Namespace,
			"-o", "jsonpath={.status.phase}/{.status.containerStatuses[0].state.waiting.reason}")
		t.Skipf("rhfakes pod never became Ready (%v; pod state %q) — "+
			"the collector image likely has no shell, which the fixture requires; "+
			"rh-exporter e2e tests need a shell-enabled image", err, podState)
	}

	// Probe sh explicitly before relying on it.
	if out, err := runKubectl("exec", "-n", env.Namespace, rhFakesPod,
		"--", "sh", "-c", "echo ok"); err != nil || strings.TrimSpace(out) != "ok" {
		t.Skipf("cannot exec sh in pod %s (%v, output %q) — the rh-exporter e2e tests require a shell in the collector image",
			rhFakesPod, err, out)
	}

	// Pipe the binary into the pod and start the servers detached.
	bin, err := os.Open(binary)
	if err != nil {
		t.Fatalf("open built rhfakes binary: %v", err)
	}
	defer bin.Close()
	kubectlWithStdin(t, bin, "exec", "-i", "-n", env.Namespace, rhFakesPod,
		"--", "sh", "-c", fmt.Sprintf("mkdir -p %s && cat > %s && chmod +x %s", rhFakesDir, rhFakesBin, rhFakesBin))
	kubectl(t, "exec", "-n", env.Namespace, rhFakesPod, "--", "sh", "-c",
		fmt.Sprintf("%s -dir %s >%s/server.log 2>&1 &", rhFakesBin, rhFakesDir, rhFakesDir))

	var apiCA, ingressCA string
	pollUntil(t, pollTimeout, 2*time.Second, "rhfakes ready marker", func() bool {
		ready, _ := runKubectl("exec", "-n", env.Namespace, rhFakesPod,
			"--", "sh", "-c", "test -f "+rhFakesDir+"/ready && echo ready")
		if strings.TrimSpace(ready) != "ready" {
			return false
		}
		apiCA = kubectlQuiet(t, "exec", "-n", env.Namespace, rhFakesPod, "--", "cat", rhFakesDir+"/api-ca.pem")
		ingressCA = kubectlQuiet(t, "exec", "-n", env.Namespace, rhFakesPod, "--", "cat", rhFakesDir+"/ingress-ca.pem")
		return apiCA != "" && ingressCA != ""
	})

	// Service (three ports), ingress CA ConfigMap for the collector's
	// tls.ca_file, and the synthetic ServiceAccount credentials the
	// collector mounts at the standard projected path: token plus the
	// mock API's CA as ca.crt.
	kubectlApplyNS(t, env.Namespace, fmt.Sprintf(`---
apiVersion: v1
kind: Secret
metadata:
  name: %s
stringData:
  token: %s
  ca.crt: |
%s
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: %s
data:
  %s: |
%s
---
apiVersion: v1
kind: Service
metadata:
  name: %s
spec:
  selector:
    app: %s
  ports:
  - name: api
    port: %d
    targetPort: %d
  - name: ingress
    port: %d
    targetPort: %d
`, rhSASecret, rhSyntheticSAToken, indentYAMLBlock(apiCA, 4),
		rhIngressCACM, rhIngressCAKey, indentYAMLBlock(ingressCA, 4),
		rhFakesPod, rhFakesPod,
		rhFakesAPIPort, rhFakesAPIPort, rhFakesIngPort, rhFakesIngPort))
}

// --- fixture control and observation ---

// rhIngressSetMode switches the mock ingress response mode, deploying
// the fixture first if no test has needed it yet (mode may be set before
// any collector deployment).
func rhIngressSetMode(t *testing.T, mode string) {
	t.Helper()
	ensureRHFakes(t)
	kubectlWithStdin(t, strings.NewReader(mode),
		"exec", "-i", "-n", env.Namespace, rhFakesPod, "--",
		"sh", "-c", "cat > "+rhFakesDir+"/mode")
}

// rhSetRegistryAuth rotates the registry auth served by the mock API,
// deploying the fixture first if no test has needed it yet.
func rhSetRegistryAuth(t *testing.T, auth string) {
	t.Helper()
	ensureRHFakes(t)
	kubectlWithStdin(t, strings.NewReader(auth),
		"exec", "-i", "-n", env.Namespace, rhFakesPod, "--",
		"sh", "-c", "cat > "+rhFakesDir+"/api-auth")
}

// rhRecordedIngressRequest is one parsed line of the mock ingress
// requests.log.
type rhRecordedIngressRequest struct {
	Mode        string
	Status      int
	Bearer      string
	UserAgent   string
	ContentType string
	Body        []byte // decoded from body_b64
}

// rhIngressRequests returns all ingress requests recorded so far.
func rhIngressRequests(t *testing.T) []rhRecordedIngressRequest {
	t.Helper()
	out, err := runKubectl("exec", "-n", env.Namespace, rhFakesPod, "--", "cat", rhFakesDir+"/requests.log")
	if err != nil {
		if strings.Contains(err.Error(), "No such file") ||
			strings.Contains(err.Error(), "exited with code 1") {
			return nil
		}
		t.Fatalf("read rhfakes requests.log: %v", err)
	}
	var requests []rhRecordedIngressRequest
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		var rec struct {
			Mode        string `json:"mode"`
			Status      int    `json:"status"`
			Bearer      string `json:"bearer"`
			UserAgent   string `json:"user_agent"`
			ContentType string `json:"content_type"`
			BodyB64     string `json:"body_b64"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("parse rhfakes request line %q: %v", line, err)
		}
		body, err := base64.StdEncoding.DecodeString(rec.BodyB64)
		if err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		requests = append(requests, rhRecordedIngressRequest{
			Mode: rec.Mode, Status: rec.Status, Bearer: rec.Bearer,
			UserAgent: rec.UserAgent, ContentType: rec.ContentType, Body: body,
		})
	}
	return requests
}

// rhAPIReadCounts returns how often the mock API served the pull-secret
// and the ClusterVersion.
func rhAPIReadCounts(t *testing.T) (secrets, versions int) {
	t.Helper()
	out, err := runKubectl("exec", "-n", env.Namespace, rhFakesPod, "--", "cat", rhFakesDir+"/apireads.log")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		var rec struct {
			Path string `json:"path"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("parse rhfakes apireads line %q: %v", line, err)
		}
		switch rec.Path {
		case "/api/v1/namespaces/openshift-config/secrets/pull-secret":
			secrets++
		case "/apis/config.openshift.io/v1/clusterversions/version":
			versions++
		}
	}
	return secrets, versions
}

// --- rh collector deployment ---

// rhCollectorConfig controls the rh exporter's queue and retry settings
// for a test deployment.
type rhCollectorConfig struct {
	name         string
	queueSize    int64
	minSize      int64
	flushTimeout time.Duration
	retryInitial time.Duration
	retryElapsed time.Duration
}

func defaultRHCollectorConfig(name string) rhCollectorConfig {
	// Fast shape for tests: quiet-cluster flush at 2s (min_size
	// unreachable for test-sized batches), quick retries.
	return rhCollectorConfig{
		name:         name,
		queueSize:    128 << 20,
		minSize:      4 << 20,
		flushTimeout: 2 * time.Second,
		retryInitial: 1 * time.Second,
		retryElapsed: 10 * time.Minute,
	}
}

// rhCollector is a deployed collector whose traces pipeline fans out to
// the rh exporter (uploading to the mock ingress) and a sibling file
// exporter recording every received span.
type rhCollector struct {
	name       string
	otlpAddr   string
	healthAddr string
	pfOTLP     *portForward
	pfHealth   *portForward
}

func (c *rhCollector) podName(t *testing.T) string {
	t.Helper()
	return kubectl(t, "get", "pod", "-n", env.Namespace, "-l", "app="+c.name,
		"-o", "jsonpath={.items[0].metadata.name}")
}

func (c *rhCollector) logsSince(t *testing.T, since time.Time) string {
	t.Helper()
	return kubectl(t, "logs", "-n", env.Namespace, c.podName(t),
		"--since-time="+since.UTC().Format(time.RFC3339Nano))
}

// logsSinceErr is logsSince without the test-fatal behavior, for polling
// loops that prefer to retry on transient API-server errors (e.g. TLS
// handshake timeouts) instead of failing the test.
func (c *rhCollector) logsSinceErr(since time.Time) (string, error) {
	pod, err := runKubectl("get", "pod", "-n", env.Namespace, "-l", "app="+c.name,
		"-o", "jsonpath={.items[0].metadata.name}")
	if err != nil {
		return "", err
	}
	return runKubectl("logs", "-n", env.Namespace, pod,
		"--since-time="+since.UTC().Format(time.RFC3339Nano))
}

// dumpRHDiagnostics writes the deployed collector config, its logs, and
// the fixture's request and API-read logs into the test failure output,
// so a queue-full (or similar) assertion failure is debuggable from the
// CI log alone. Best-effort: individual pieces may be empty.
func (c *rhCollector) dumpRHDiagnostics(t *testing.T, since time.Time) {
	t.Helper()
	config, _ := runKubectl("get", "configmap", "-n", env.Namespace, c.name+"-config",
		"-o", "jsonpath={.data.config\\.yaml}")
	logs, _ := c.logsSinceErr(since)
	requests, _ := runKubectl("exec", "-n", env.Namespace, rhFakesPod, "--",
		"cat", rhFakesDir+"/requests.log")
	apiReads, _ := runKubectl("exec", "-n", env.Namespace, rhFakesPod, "--",
		"cat", rhFakesDir+"/apireads.log")
	t.Logf("=== deployed config (%s-config) ===\n%s", c.name, config)
	t.Logf("=== collector logs since %s ===\n%s", since.UTC().Format(time.RFC3339), logs)
	t.Logf("=== ingress requests.log (tail) ===\n%s", lastLines(requests, 20))
	t.Logf("=== API reads (tail) ===\n%s", lastLines(apiReads, 20))
}

// lastLines returns at most the final n lines of s.
func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func renderRHCollectorConfig(cfg rhCollectorConfig, endpoint string) string {
	return fmt.Sprintf(`receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317

exporters:
  rhexporter:
    endpoint: %s
    service_id: ols
    archive_path_prefix: agentic-v1/
    tls:
      ca_file: %s
    timeout: 30s
    sending_queue:
      sizer: bytes
      queue_size: %d
      num_consumers: 1
      batch:
        sizer: bytes
        min_size: %d
        max_size: %d
        flush_timeout: %s
    retry_on_failure:
      enabled: true
      initial_interval: %s
      max_interval: 5s
      max_elapsed_time: %s
  file/sibling:
    path: %s/traces.jsonl
    format: json
    create_directory: true

extensions:
  health_check:
    endpoint: 0.0.0.0:13133

service:
  extensions: [health_check]
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [rhexporter, file/sibling]
`,
		endpoint,
		rhIngressCAMount+"/"+rhIngressCAKey,
		cfg.queueSize, cfg.minSize, cfg.minSize, cfg.flushTimeout,
		cfg.retryInitial, cfg.retryElapsed, rhSiblingDataDir)
}

func renderRHCollectorManifest(cfg rhCollectorConfig, config string) string {
	indented := ""
	for _, line := range strings.Split(config, "\n") {
		indented += "    " + line + "\n"
	}
	return fmt.Sprintf(`---
apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-config
data:
  config.yaml: |
%s
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: %s
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: %s
  template:
    metadata:
      labels:
        app: %s
    spec:
      automountServiceAccountToken: false
      containers:
      - name: collector
        image: %s
        imagePullPolicy: Always
        args: ["--config=/etc/otelcol/config.yaml"]
        env:
        - name: KUBERNETES_SERVICE_HOST
          value: %s
        - name: KUBERNETES_SERVICE_PORT
          value: "%d"
        ports:
        - containerPort: 4317
          name: otlp-grpc
        - containerPort: 13133
          name: health
        volumeMounts:
        - name: config
          mountPath: /etc/otelcol
          readOnly: true
        - name: rh-ca
          mountPath: %s
          readOnly: true
        - name: rh-sa
          mountPath: /var/run/secrets/kubernetes.io/serviceaccount
          readOnly: true
        - name: sibling-data
          mountPath: %s
        readinessProbe:
          httpGet:
            path: /
            port: 13133
          initialDelaySeconds: 5
          periodSeconds: 5
        resources:
          requests:
            memory: "128Mi"
            cpu: "100m"
          limits:
            memory: "256Mi"
      volumes:
      - name: config
        configMap:
          name: %s-config
      - name: rh-ca
        configMap:
          name: %s
      - name: rh-sa
        secret:
          secretName: %s
      - name: sibling-data
        emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: %s
spec:
  selector:
    app: %s
  ports:
  - port: 4317
    targetPort: 4317
    name: otlp-grpc
  - port: 13133
    targetPort: 13133
    name: health
`,
		cfg.name, indented, cfg.name, cfg.name, cfg.name, getCollectorImage(),
		rhFakesPod+"."+env.Namespace+".svc", rhFakesAPIPort,
		rhIngressCAMount, rhSiblingDataDir,
		cfg.name, rhIngressCACM, rhSASecret, cfg.name, cfg.name)
}

// deployRHCollector deploys a collector fanning traces out to the rh
// exporter and the sibling file exporter, waits for rollout and health,
// and sets up port-forwards. The deployment is deleted on test cleanup.
func deployRHCollector(t *testing.T, tweaks ...func(*rhCollectorConfig)) *rhCollector {
	t.Helper()
	ensureRHFakes(t)

	cfg := defaultRHCollectorConfig("otel-collector-rh-" + fmt.Sprint(time.Now().UnixMilli()%100000))
	for _, tweak := range tweaks {
		tweak(&cfg)
	}

	endpoint := fmt.Sprintf("https://%s.%s.svc:%d%s",
		rhFakesPod, env.Namespace, rhFakesIngPort, rhIngressUploadPath)
	kubectlApplyNS(t, env.Namespace, renderRHCollectorManifest(cfg,
		renderRHCollectorConfig(cfg, endpoint)))
	t.Cleanup(func() {
		kubectlDeleteBestEffort("deployment", cfg.name, "-n", env.Namespace)
		kubectlDeleteBestEffort("svc", cfg.name, "-n", env.Namespace)
		kubectlDeleteBestEffort("configmap", cfg.name+"-config", "-n", env.Namespace)
	})
	waitForRollout(t, env.Namespace, "deployment", cfg.name)

	clientset := newK8sClientset()
	pfOTLP := newPortForward(clientset, env.Namespace, cfg.name, 4317)
	pfHealth := newPortForward(clientset, env.Namespace, cfg.name, 13133)
	t.Cleanup(func() {
		pfOTLP.Stop()
		pfHealth.Stop()
	})
	if err := waitHealthy(pfHealth.Addr(), pollTimeout); err != nil {
		t.Fatalf("rh collector %s health check: %v", cfg.name, err)
	}

	return &rhCollector{
		name:       cfg.name,
		otlpAddr:   pfOTLP.Addr(),
		healthAddr: pfHealth.Addr(),
		pfOTLP:     pfOTLP,
		pfHealth:   pfHealth,
	}
}

// --- OTLP trace sending ---

// sendRHTraceBatchErr sends one small OTLP trace batch with a unique span
// marker, returning any gRPC error so callers can assert producer-side
// success.
func sendRHTraceBatchErr(t *testing.T, addr, marker string, payloadBytes int) error {
	t.Helper()
	seed := markerSeed(marker)
	payload := marker
	if payloadBytes > len(marker) {
		payload += strings.Repeat("x", payloadBytes-len(marker))
	}
	start := uint64(time.Now().UnixNano())
	request := &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				stringAttribute("service.name", "lightspeed-agentic-sandbox"),
				stringAttribute(requestMarkerAttribute, marker),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: "rh-e2e", Version: "1.0"},
				Spans: []*tracepb.Span{{
					TraceId:           traceID(seed),
					SpanId:            spanID(seed),
					Name:              marker,
					StartTimeUnixNano: start,
					EndTimeUnixNano:   start + uint64(time.Millisecond),
					Attributes: []*commonpb.KeyValue{
						stringAttribute(requestMarkerAttribute, marker),
						stringAttribute("e2e.payload", payload),
					},
				}},
			}},
		}},
	}

	connection, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial collector at %s: %v", addr, err)
	}
	defer func() { _ = connection.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = collectortracepb.NewTraceServiceClient(connection).Export(ctx, request)
	return err
}

// sendRHTraceBatch sends one OTLP trace batch, failing the test if the
// collector rejects it (the producer-side success assertion).
func sendRHTraceBatch(t *testing.T, addr, marker string) {
	t.Helper()
	if err := sendRHTraceBatchErr(t, addr, marker, 0); err != nil {
		t.Fatalf("OTLP export of trace batch %q failed: %v", marker, err)
	}
}

// markerSeed derives a deterministic span-ID seed from a marker.
func markerSeed(marker string) byte {
	var seed byte
	for _, r := range marker {
		seed = seed*31 + byte(r)
	}
	if seed == 0 {
		seed = 1
	}
	return seed
}

// --- upload assertions ---

// rhParsedUpload is the decoded multipart/TAR content of one recorded
// upload request.
type rhParsedUpload struct {
	formName        string
	filename        string
	partContentType string
	memberName      string
	memberContent   string
}

// parseRHUpload decodes the recorded request body: the multipart framing,
// the single gzip TAR member, and its JSON content.
func parseRHUpload(t *testing.T, req rhRecordedIngressRequest) rhParsedUpload {
	t.Helper()
	mediaType, params, err := mime.ParseMediaType(req.ContentType)
	if err != nil {
		t.Fatalf("parse recorded Content-Type %q: %v", req.ContentType, err)
	}
	if mediaType != "multipart/form-data" {
		t.Fatalf("recorded Content-Type = %q, want multipart/form-data", mediaType)
	}
	mr := multipart.NewReader(bytes.NewReader(req.Body), params["boundary"])
	part, err := mr.NextPart()
	if err != nil {
		t.Fatalf("read first multipart part: %v", err)
	}
	parsed := rhParsedUpload{
		formName:        part.FormName(),
		filename:        part.FileName(),
		partContentType: part.Header.Get("Content-Type"),
	}
	body, err := io.ReadAll(part)
	if err != nil {
		t.Fatalf("read multipart part body: %v", err)
	}
	if _, err := mr.NextPart(); !errors.Is(err, io.EOF) {
		t.Fatalf("upload multipart body has more than one part (next part error: %v); want exactly one", err)
	}

	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("gzip-decode upload body: %v", err)
	}
	tr := tar.NewReader(gz)
	header, err := tr.Next()
	if err != nil {
		t.Fatalf("read first TAR member: %v", err)
	}
	parsed.memberName = header.Name
	content, err := io.ReadAll(tr)
	if err != nil {
		t.Fatalf("read TAR member content: %v", err)
	}
	parsed.memberContent = string(content)
	if _, err := tr.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("upload TAR has more than one member (next member error: %v); want exactly one", err)
	}
	return parsed
}

// rhIngressRequestsForMarker returns recorded requests (any status)
// whose TAR member content contains the span marker.
func rhIngressRequestsForMarker(t *testing.T, marker string) []rhRecordedIngressRequest {
	t.Helper()
	var matches []rhRecordedIngressRequest
	for _, req := range rhIngressRequests(t) {
		parsed := parseRHUpload(t, req)
		if strings.Contains(parsed.memberContent, marker) {
			matches = append(matches, req)
		}
	}
	return matches
}

// assertRHUpload asserts the full wire shape of one recorded upload:
// headers, multipart framing, TAR member name, JSON array content, span
// marker, cluster ID, and the (synthetic) bearer value.
func assertRHUpload(t *testing.T, req rhRecordedIngressRequest, registryAuth, marker string) {
	t.Helper()
	if req.Status != http.StatusAccepted {
		t.Errorf("upload response status = %d, want 202", req.Status)
	}
	if req.Bearer != registryAuth {
		t.Errorf("bearer = %q, want the current registry auth %q", req.Bearer, registryAuth)
	}
	if !strings.Contains(req.UserAgent, "cluster/"+rhSyntheticClusterID) {
		t.Errorf("User-Agent = %q, want it to contain cluster/%s", req.UserAgent, rhSyntheticClusterID)
	}

	parsed := parseRHUpload(t, req)
	if parsed.formName != "file" {
		t.Errorf("multipart field name = %q, want %q", parsed.formName, "file")
	}
	if parsed.filename != "lightspeed-assistant.tgz" {
		t.Errorf("multipart filename = %q, want %q", parsed.filename, "lightspeed-assistant.tgz")
	}
	if parsed.partContentType != "application/vnd.redhat.ols.periodic+tar" {
		t.Errorf("multipart part Content-Type = %q, want %q",
			parsed.partContentType, "application/vnd.redhat.ols.periodic+tar")
	}
	if matched, err := regexp.MatchString(rhMemberRe, parsed.memberName); err != nil || !matched {
		t.Errorf("TAR member name = %q, want match %s", parsed.memberName, rhMemberRe)
	}
	var array []json.RawMessage
	if err := json.Unmarshal([]byte(parsed.memberContent), &array); err != nil {
		t.Errorf("TAR member content is not a JSON array: %v", err)
	} else if len(array) != 1 {
		t.Errorf("JSON array length = %d, want 1", len(array))
	}
	if !strings.Contains(parsed.memberContent, marker) {
		t.Errorf("TAR member content does not contain span marker %q", marker)
	}
}

// --- sibling backend assertions ---

// rhSiblingContent returns the concatenated content of the sibling file
// exporter's output in the given collector pod. The exporter writes one
// OTLP JSON batch per line; the raw text is enough for presence checks
// because markers are unique strings.
func rhSiblingContent(t *testing.T, c *rhCollector) string {
	t.Helper()
	pod := c.podName(t)
	listing, err := runKubectl("exec", "-n", env.Namespace, pod, "--", "sh", "-c",
		"ls "+rhSiblingDataDir+" 2>/dev/null")
	if err != nil || strings.TrimSpace(listing) == "" {
		return ""
	}
	var content strings.Builder
	for _, file := range strings.Fields(listing) {
		content.WriteString(kubectlQuiet(t, "exec", "-n", env.Namespace, pod, "--",
			"cat", rhSiblingDataDir+"/"+file))
	}
	return content.String()
}
