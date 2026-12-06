package rhexporter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/consumer/consumererror"
)

const (
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"
	pullSecretPath    = "/api/v1/namespaces/openshift-config/secrets/pull-secret"
	versionPath       = "/apis/config.openshift.io/v1/clusterversions/version"
)

// Minimum spacing between pull-secret fetch attempts: a failed or
// 401-triggered read is retried at most this often, bounding API-server
// load while a misconfigured secret persists.
const refreshInterval = time.Minute

// RFC 6750 bearer credentials must be a single b64token.
var validBearer = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

type credentials struct {
	auth, clusterID string
	generation      uint64
}

type credentialSource struct {
	tokenFile, caFile string
	policy            configtls.ClientConfig

	// Serialize cache fills so parallel consumers don't multiply API requests.
	mu          sync.Mutex
	client      *http.Client
	endpoint    string
	cached      credentials
	nextRefresh time.Time

	// now is time.Now in production; tests substitute a controllable clock
	// so the refresh throttle (refreshInterval) can be exercised without
	// real sleeps. Safe because all uses are serialized under mu.
	now func() time.Time

	// lastFetchErr is the error returned by the most recent failed
	// attempt to read the pull secret. While the throttle window holds,
	// get() returns this error (wrapped in a "pull-secret fetch throttled"
	// message) instead of querying the API server again; wrapping keeps
	// consumererror.IsPermanent accurate for callers of get(): a malformed
	// secret still reads as do-not-retry, a transient API failure still
	// reads as retry-later.
	lastFetchErr error
}

func newCredentialSource(policy configtls.ClientConfig) *credentialSource {
	return &credentialSource{tokenFile: serviceAccountDir + "token", caFile: serviceAccountDir + "ca.crt", policy: policy, now: time.Now}
}

func (a *credentialSource) initClient(ctx context.Context) error {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return errors.New("Kubernetes API address unavailable")
	}
	// Never inherit ingress trust roots, client certificates, or proxy settings.
	policy := configtls.ClientConfig{Config: configtls.Config{CAFile: a.caFile, MinVersion: a.policy.MinVersion, MaxVersion: a.policy.MaxVersion, CipherSuites: a.policy.CipherSuites, IncludeInsecureCipherSuites: a.policy.IncludeInsecureCipherSuites}}
	tlsCfg, err := policy.LoadTLSConfig(ctx)
	if err != nil {
		return fmt.Errorf("loading ServiceAccount CA: %w", err)
	}
	a.endpoint = "https://" + net.JoinHostPort(host, port)
	a.client = &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}, Timeout: 30 * time.Second, CheckRedirect: noRedirect}
	return nil
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func (a *credentialSource) read(ctx context.Context, path string, out any) error {
	token, err := os.ReadFile(a.tokenFile)
	if err != nil {
		return fmt.Errorf("reading ServiceAccount token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.endpoint+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("Kubernetes GET %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Kubernetes GET %s: HTTP %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(out); err != nil {
		return fmt.Errorf("Kubernetes GET %s: invalid response", path)
	}
	return nil
}

func (a *credentialSource) get(ctx context.Context) (credentials, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.client == nil {
		if err := a.initClient(ctx); err != nil {
			return credentials{}, err
		}
	}
	// At most one credential fetch per refreshInterval after any failed
	// attempt (and after any post-401 refresh attempt): a persistently
	// failing read must not turn into one API-server call per exported
	// batch. The check only gates calls that would hit the API server; a
	// fully populated cache returns below without consulting it.
	if (a.cached.auth == "" || a.cached.clusterID == "") && !a.nextRefresh.IsZero() {
		if a.now().Before(a.nextRefresh) {
			if a.lastFetchErr != nil {
				return credentials{}, fmt.Errorf("credential fetch throttled, last attempt: %w", a.lastFetchErr)
			}
			return credentials{}, errors.New("credential fetch throttled")
		}
	}
	if a.cached.auth == "" {
		// A refresh attempt (a previous token was invalidated by a 401)
		// arms the throttle whether it succeeds or fails, so repeated 401s
		// cannot force more than one pull-secret read per refreshInterval.
		if a.cached.generation != 0 {
			a.nextRefresh = a.now().Add(refreshInterval)
		}
		auth, err := a.fetchAuth(ctx)
		if err != nil {
			a.lastFetchErr = err
			a.nextRefresh = a.now().Add(refreshInterval)
			return credentials{}, err
		}
		a.lastFetchErr = nil
		a.cached.auth = auth
		a.cached.generation++
	}
	if a.cached.clusterID == "" {
		var version struct {
			Spec struct {
				ClusterID string `json:"clusterID"`
			} `json:"spec"`
		}
		if err := a.read(ctx, versionPath, &version); err != nil {
			a.lastFetchErr = err
			a.nextRefresh = a.now().Add(refreshInterval)
			return credentials{}, err
		}
		if version.Spec.ClusterID == "" {
			err := errors.New("ClusterVersion missing spec.clusterID")
			a.lastFetchErr = err
			a.nextRefresh = a.now().Add(refreshInterval)
			return credentials{}, err
		}
		a.lastFetchErr = nil
		a.cached.clusterID = version.Spec.ClusterID
	}
	return a.cached, nil
}

// fetchAuth reads the pull secret and extracts the cloud.openshift.com
// bearer. Parse and validation failures cannot resolve without operator
// action, so they are marked non-retryable for the caller's retry logic
// (the fetch itself is still re-attempted once a minute under the
// throttle, so a corrected secret is picked up).
func (a *credentialSource) fetchAuth(ctx context.Context) (string, error) {
	var secret struct {
		Data map[string][]byte `json:"data"`
	}
	if err := a.read(ctx, pullSecretPath, &secret); err != nil {
		return "", err
	}
	var dockerconfig struct {
		Auths map[string]struct {
			Auth string `json:"auth"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(secret.Data[".dockerconfigjson"], &dockerconfig); err != nil {
		return "", consumererror.NewPermanent(errors.New("pull-secret: invalid .dockerconfigjson"))
	}
	auth := dockerconfig.Auths["cloud.openshift.com"].Auth
	if strings.TrimSpace(auth) == "" {
		return "", consumererror.NewPermanent(errors.New("pull-secret: missing cloud.openshift.com auth"))
	}
	if !validBearer.MatchString(auth) {
		return "", consumererror.NewPermanent(errors.New("pull-secret: invalid cloud.openshift.com auth"))
	}
	return auth, nil
}

// invalidate drops the cached auth token after the ingress rejected it
// with a 401, so the next get() refreshes it under the throttle.
//
// Uploads run concurrently, so a 401 can arrive late: a request sent
// with the generation-N token may still be in flight when another
// worker's 401 has already triggered a refresh to generation N+1. The
// generation check ignores those stale rejections — clearing the newer
// token because of an older one's failure would cause a pointless extra
// refresh (and, if the new token is fine, a needless minute of
// throttled uploads).
func (a *credentialSource) invalidate(c credentials) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cached.generation == c.generation {
		a.cached.auth = ""
	}
}
func (a *credentialSource) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.client != nil {
		a.client.CloseIdleConnections()
	}
}
