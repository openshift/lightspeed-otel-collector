// Command rhfakes is a self-contained fixture for cluster-level e2e tests
// of the rh exporter. It bundles the three services a test needs behind
// one pod and one data directory:
//
//   - a mock Kubernetes API (TLS), serving the two objects the exporter
//     reads: Secret openshift-config/pull-secret (whose cloud.openshift.com
//     auth comes from the <dir>/api-auth file, so rotation is testable)
//     and ClusterVersion version (fixed cluster ID);
//   - a mock Red Hat ingress (TLS) on the upload path, with response modes
//     selected via <dir>/mode: 202, 401, 403, 500, hang, and 401-stale
//     (401 for any bearer other than the current api-auth value — the
//     deterministic credential-rotation scenario).
//
// Every ingress request is appended to <dir>/requests.log and every mock
// API read to <dir>/apireads.log as JSON lines. The sibling trace backend
// for the queue-full isolation test is a file exporter in the collector
// under test (see rh_helpers_test.go), not a service here. All
// credentials involved are synthetic fixture values supplied by the
// test, so recording their values in the logs is safe and lets tests
// assert rotation.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

const (
	ingressUploadPath   = "/api/ingress/v1/upload"
	pullSecretAPIPath   = "/api/v1/namespaces/openshift-config/secrets/pull-secret"
	clusterVersionPath  = "/apis/config.openshift.io/v1/clusterversions/version"
	syntheticClusterID  = "rh-e2e-cluster"
	syntheticSAToken    = "synthetic-sa-token"
	defaultRegistryAuth = "synthetic-auth-1"

	hangDuration = 10 * time.Minute
)

// ingressRequest is one JSON line of requests.log.
type ingressRequest struct {
	TS          string `json:"ts"`
	Mode        string `json:"mode"`
	Status      int    `json:"status"`
	Bearer      string `json:"bearer"`
	UserAgent   string `json:"user_agent"`
	ContentType string `json:"content_type"`
	BodyB64     string `json:"body_b64"`
}

// apiRead is one JSON line of apireads.log.
type apiRead struct {
	TS     string `json:"ts"`
	Path   string `json:"path"`
	Status int    `json:"status"`
}

type server struct {
	dir     string
	counter atomic.Uint64
}

func (s *server) file(name string) string { return filepath.Join(s.dir, name) }

func (s *server) readFile(name, fallback string) string {
	b, err := os.ReadFile(s.file(name))
	if err != nil || strings.TrimSpace(string(b)) == "" {
		return fallback
	}
	return strings.TrimSpace(string(b))
}

func (s *server) appendLog(name string, record any) {
	line, err := json.Marshal(record)
	if err != nil {
		log.Printf("rhfakes: encoding %s record: %v", name, err)
		return
	}
	f, err := os.OpenFile(s.file(name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Printf("rhfakes: opening %s: %v", name, err)
		return
	}
	defer f.Close()
	if _, err := f.Write(append(line, '\n')); err != nil {
		log.Printf("rhfakes: writing %s: %v", name, err)
	}
}

// --- mock Kubernetes API ---

func (s *server) serveAPI(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+syntheticSAToken {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case pullSecretAPIPath:
		registryAuth := s.readFile("api-auth", defaultRegistryAuth)
		dockerConfig := fmt.Sprintf(`{"auths":{"cloud.openshift.com":{"auth":%q}}}`, registryAuth)
		secret := map[string]map[string][]byte{"data": {".dockerconfigjson": []byte(dockerConfig)}}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(secret)
		s.appendLog("apireads.log", apiRead{TS: now(), Path: r.URL.Path, Status: http.StatusOK})
	case clusterVersionPath:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fmt.Sprintf(`{"spec":{"clusterID":%q}}`, syntheticClusterID)))
		s.appendLog("apireads.log", apiRead{TS: now(), Path: r.URL.Path, Status: http.StatusOK})
	default:
		http.NotFound(w, r)
	}
}

// --- mock ingress ---

func (s *server) serveIngress(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != ingressUploadPath {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 112<<20))
	if err != nil {
		http.Error(w, "reading body: "+err.Error(), http.StatusBadRequest)
		return
	}

	mode := s.readFile("mode", "202")
	bearer, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")

	status, hang := 0, false
	switch mode {
	case "202":
		status = http.StatusAccepted
	case "401":
		status = http.StatusUnauthorized
	case "401-stale":
		// Reject any bearer other than the current registry auth, so the
		// rotation scenario is deterministic: the cached (old) credential
		// gets exactly one 401, the refreshed one is accepted.
		if strings.TrimSpace(bearer) == s.readFile("api-auth", defaultRegistryAuth) {
			status = http.StatusAccepted
		} else {
			status = http.StatusUnauthorized
		}
	case "403":
		status = http.StatusForbidden
	case "500":
		status = http.StatusInternalServerError
	case "hang":
		hang = true
	default:
		status = http.StatusInternalServerError
	}

	s.appendLog("requests.log", ingressRequest{
		TS: now(), Mode: mode, Status: status, Bearer: strings.TrimSpace(bearer),
		UserAgent: r.Header.Get("User-Agent"), ContentType: r.Header.Get("Content-Type"),
		BodyB64: base64.StdEncoding.EncodeToString(body),
	})

	if hang {
		time.Sleep(hangDuration)
		http.Error(w, "hang mode: intentional stall", http.StatusServiceUnavailable)
		return
	}
	if status == http.StatusAccepted {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"request_id":"fake-%d"}`, s.counter.Add(1))
		return
	}
	http.Error(w, "mode "+mode, status)
}

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// --- TLS ---

// generateSelfSignedCert creates a self-signed ECDSA P-256 certificate
// valid for the given service name (plus localhost), and the CA PEM to
// hand to the collector's tls.ca_file / ServiceAccount ca.crt.
func generateSelfSignedCert(commonName string, namespace string) (tls.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("generating key: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("generating serial: %w", err)
	}
	template := x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:         true,
		DNSNames:     []string{"localhost", commonName, commonName + "." + namespace + ".svc", commonName + "." + namespace + ".svc.cluster.local"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("creating certificate: %w", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("marshaling key: %w", err)
	}
	cert, err := tls.X509KeyPair(caPEM, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("building key pair: %w", err)
	}
	return cert, caPEM, nil
}

func run(dir, apiAddr, ingressAddr, namespaceFile string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating data dir %s: %w", dir, err)
	}
	namespace := ""
	if b, err := os.ReadFile(namespaceFile); err == nil {
		namespace = strings.TrimSpace(string(b))
	}

	s := &server{dir: dir}
	apiCert, apiCA, err := generateSelfSignedCert("rh-fakes", namespace)
	if err != nil {
		return err
	}
	ingressCert, ingressCA, err := generateSelfSignedCert("rh-fakes", namespace)
	if err != nil {
		return err
	}
	if err := os.WriteFile(s.file("api-ca.pem"), apiCA, 0o644); err != nil {
		return fmt.Errorf("writing api-ca.pem: %w", err)
	}
	if err := os.WriteFile(s.file("ingress-ca.pem"), ingressCA, 0o644); err != nil {
		return fmt.Errorf("writing ingress-ca.pem: %w", err)
	}

	apiListener, err := tls.Listen("tcp", apiAddr, &tls.Config{Certificates: []tls.Certificate{apiCert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		return fmt.Errorf("listening on %s: %w", apiAddr, err)
	}
	ingressListener, err := tls.Listen("tcp", ingressAddr, &tls.Config{Certificates: []tls.Certificate{ingressCert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		return fmt.Errorf("listening on %s: %w", ingressAddr, err)
	}
	// Signal readiness only after every listener is bound.
	if err := os.WriteFile(s.file("ready"), []byte("ok\n"), 0o644); err != nil {
		return fmt.Errorf("writing ready marker: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/", s.serveAPI)
	mux.HandleFunc("/apis/", s.serveAPI)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	go func() {
		log.Printf("rhfakes: mock API: %v", (&http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}).Serve(apiListener))
	}()
	log.Printf("rhfakes: mock ingress: %v", (&http.Server{Handler: http.HandlerFunc(s.serveIngress), ReadHeaderTimeout: 10 * time.Second}).Serve(ingressListener))
	select {}
}

func main() {
	dir := flag.String("dir", "/tmp/rhfakes", "data directory (control files and logs)")
	apiAddr := flag.String("api-addr", ":9443", "mock Kubernetes API listen address (TLS)")
	ingressAddr := flag.String("ingress-addr", ":8443", "mock ingress listen address (TLS)")
	namespaceFile := flag.String("namespace-file",
		"/var/run/secrets/kubernetes.io/serviceaccount/namespace",
		"file holding the pod namespace, used for TLS SANs")
	flag.Parse()
	if err := run(*dir, *apiAddr, *ingressAddr, *namespaceFile); err != nil {
		log.Fatalf("rhfakes: %v", err)
	}
}
