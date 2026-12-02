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

// RFC 6750 bearer credentials must be a single b64token.
var validBearer = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)

type credentials struct {
	auth, clusterID string
	generation      uint64
}

type credentialSource struct {
	tokenFile, caFile string
	policy            configtls.ClientConfig
	now               func() time.Time
	// Serialize cache fills so parallel consumers don't multiply API requests.
	mu          sync.Mutex
	client      *http.Client
	endpoint    string
	cached      credentials
	nextRefresh time.Time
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
	if a.cached.auth == "" {
		if a.cached.generation != 0 {
			now := a.now()
			if now.Before(a.nextRefresh) {
				return credentials{}, errors.New("pull-secret refresh throttled after ingress 401")
			}
			a.nextRefresh = now.Add(time.Minute)
		}
		var secret struct {
			Data map[string][]byte `json:"data"`
		}
		if err := a.read(ctx, pullSecretPath, &secret); err != nil {
			return credentials{}, err
		}
		var docker struct {
			Auths map[string]struct {
				Auth string `json:"auth"`
			} `json:"auths"`
		}
		if err := json.Unmarshal(secret.Data[".dockerconfigjson"], &docker); err != nil {
			return credentials{}, consumererror.NewPermanent(errors.New("pull-secret: invalid .dockerconfigjson"))
		}
		auth := docker.Auths["cloud.openshift.com"].Auth
		if strings.TrimSpace(auth) == "" {
			return credentials{}, consumererror.NewPermanent(errors.New("pull-secret: missing cloud.openshift.com auth"))
		}
		if !validBearer.MatchString(auth) {
			return credentials{}, consumererror.NewPermanent(errors.New("pull-secret: invalid cloud.openshift.com auth"))
		}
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
			return credentials{}, err
		}
		if version.Spec.ClusterID == "" {
			return credentials{}, errors.New("ClusterVersion missing spec.clusterID")
		}
		a.cached.clusterID = version.Spec.ClusterID
	}
	return a.cached, nil
}

// Ignore delayed 401 responses from requests using an older generation.
func (a *credentialSource) reject(c credentials) {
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
