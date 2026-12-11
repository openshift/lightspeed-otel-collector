package rhexporter

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
)

func credentialFixture(t *testing.T, handler http.HandlerFunc) *credentialSource {
	t.Helper()
	cfg := createDefaultConfig().(*Config)
	a := newCredentialSource(cfg.TLS)
	dir := t.TempDir()
	a.tokenFile = filepath.Join(dir, "token")
	a.caFile = filepath.Join(dir, "ca.crt")
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	t.Cleanup(a.close)
	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)
	t.Setenv("KUBERNETES_SERVICE_HOST", host)
	t.Setenv("KUBERNETES_SERVICE_PORT", port)
	require.NoError(t, os.WriteFile(a.tokenFile, []byte("fixture-sa"), 0600))
	require.NoError(t, os.WriteFile(a.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600))
	return a
}

func TestCredentialCacheAndRefresh(t *testing.T) {
	var secrets, versions atomic.Int32
	a := credentialFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-sa" {
			http.Error(w, "unexpected token", 403)
			return
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/openshift-config/secrets/pull-secret":
			n := secrets.Add(1)
			token := "first"
			if n > 1 {
				token = "second"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string][]byte{".dockerconfigjson": []byte(`{"auths":{"cloud.openshift.com":{"auth":"` + token + `"}}}`)}})
		case "/apis/config.openshift.io/v1/clusterversions/version":
			versions.Add(1)
			_, _ = w.Write([]byte(`{"spec":{"clusterID":"cluster"}}`))
		default:
			http.NotFound(w, r)
		}
	})
	now := time.Now()
	a.now = func() time.Time { return now }
	require.Zero(t, secrets.Load())
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := a.get(ctx)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	first, err := a.get(ctx)
	require.NoError(t, err)
	require.Equal(t, "first", first.auth)
	require.Equal(t, "cluster", first.clusterID)
	require.EqualValues(t, 1, secrets.Load())
	a.invalidate(first)
	second, err := a.get(ctx)
	require.NoError(t, err)
	require.Equal(t, "second", second.auth)
	a.invalidate(first)
	_, err = a.get(ctx)
	require.NoError(t, err)
	a.invalidate(second)
	_, err = a.get(ctx)
	require.Error(t, err)
	require.EqualValues(t, 2, secrets.Load())
	now = now.Add(refreshInterval)
	_, err = a.get(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, secrets.Load())
	require.EqualValues(t, 1, versions.Load())
}

func TestCredentialTransportUsesOnlyServiceAccountCA(t *testing.T) {
	a := credentialFixture(t, func(http.ResponseWriter, *http.Request) {})
	// Point the policy's CAFile at a nonexistent path: initClient must use
	// the ServiceAccount CA (a.caFile) instead, so its success below is the
	// proof — LoadTLSConfig would fail on file-not-found if the policy's
	// trust roots ever leaked into the API client.
	a.policy.CAFile = "/nonexistent/upload-only-ca"
	a.policy.MinVersion = "1.2"
	a.policy.CipherSuites = []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"}
	require.NoError(t, a.initClient(context.Background()))
	transport := a.client.Transport.(*http.Transport)
	require.Nil(t, transport.Proxy)
	require.EqualValues(t, tls.VersionTLS12, transport.TLSClientConfig.MinVersion)
	require.Equal(t, []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}, transport.TLSClientConfig.CipherSuites)
	require.ErrorIs(t, a.client.CheckRedirect(nil, nil), http.ErrUseLastResponse)
}

func TestCredentialErrors(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		data      string
		permanent bool
	}{{"API forbidden", 403, "fixture-sa", false}, {"malformed docker config", 200, `{"data":{".dockerconfigjson":"ew=="}}`, true}, {"missing auth", 200, `{"data":{}}`, true}} {
		t.Run(tc.name, func(t *testing.T) {
			a := credentialFixture(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.data))
			})
			_, err := a.get(context.Background())
			require.Error(t, err)
			require.Equal(t, tc.permanent, consumererror.IsPermanent(err))
			require.NotContains(t, err.Error(), "fixture-sa")
		})
	}
}

// TestCredentialFetchFailureThrottling covers failed fetches of either
// credential: the failure arms the refreshInterval throttle, an immediate
// retry is rejected without reaching the API server (inheriting the
// failure's do-not-retry status), and after refreshInterval the corrected
// source is picked up.
func TestCredentialFetchFailureThrottling(t *testing.T) {
	t.Run("invalid pull-secret bearer is not cached", func(t *testing.T) {
		var reads atomic.Int32
		a := credentialFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == versionPath {
				_, _ = w.Write([]byte(`{"spec":{"clusterID":"cluster"}}`))
				return
			}
			token := "corrected"
			if reads.Add(1) == 1 {
				token = `invalid\nsecret`
			}
			dockerconfig := []byte(`{"auths":{"cloud.openshift.com":{"auth":"` + token + `"}}}`)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string][]byte{".dockerconfigjson": dockerconfig}})
		})
		runFetchFailureThrottleScenario(t, a, &reads, true, `invalid\nsecret`, credentials{auth: "corrected", clusterID: "cluster", generation: 1})
	})
	t.Run("cluster version read fails with auth cached", func(t *testing.T) {
		var versions atomic.Int32
		a := credentialFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == pullSecretPath {
				dockerconfig := []byte(`{"auths":{"cloud.openshift.com":{"auth":"token"}}}`)
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string][]byte{".dockerconfigjson": dockerconfig}})
				return
			}
			if versions.Add(1) == 1 {
				http.Error(w, "api server unavailable", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(`{"spec":{"clusterID":"cluster"}}`))
		})
		runFetchFailureThrottleScenario(t, a, &versions, false, "", credentials{auth: "token", clusterID: "cluster", generation: 1})
	})
}

// runFetchFailureThrottleScenario drives the shared failure/throttle/
// recovery sequence against a fixture whose first read of the failing
// resource errors and whose subsequent reads succeed. reads counts the
// requests for that resource; doNotRetry is the expected
// consumererror.IsPermanent verdict for both the failure and the
// throttled retry; mustNotLeak, when set, is content that must never
// appear in an error message.
func runFetchFailureThrottleScenario(t *testing.T, a *credentialSource, reads *atomic.Int32, doNotRetry bool, mustNotLeak string, want credentials) {
	t.Helper()
	now := time.Now()
	a.now = func() time.Time { return now }
	ctx := context.Background()

	_, err := a.get(ctx)
	require.Error(t, err)
	require.Equal(t, doNotRetry, consumererror.IsPermanent(err))
	if mustNotLeak != "" {
		require.NotContains(t, err.Error(), mustNotLeak)
	}

	// The failed fetch armed the throttle (refreshInterval): an immediate
	// retry is rejected without another API call, inheriting the failure's
	// do-not-retry status through the wrapped error.
	_, err = a.get(ctx)
	require.ErrorContains(t, err, "throttled")
	require.Equal(t, doNotRetry, consumererror.IsPermanent(err))
	require.EqualValues(t, 1, reads.Load())

	now = now.Add(refreshInterval)
	got, err := a.get(ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.EqualValues(t, 2, reads.Load())
}
