package rhexporter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
)

func TestIngressUpload(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body, id  string
		permanent bool
	}{
		{"accepted", 202, `{"request_id":"abc"}`, "abc", false}, {"empty success", 202, "", "", false}, {"not accepted", 200, "no", "", false}, {"unauthorized", 401, "synthetic-auth", "", false}, {"forbidden", 403, "synthetic-auth", "", true}, {"timeout", 408, "", "", false}, {"rate limited", 429, "", "", false}, {"bad request", 400, "", "", true}, {"server failure", 503, "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer synthetic-auth" || r.Header.Get("User-Agent") != "openshift-lightspeed-operator/user-data-collection cluster/test-cluster" {
					t.Error("wrong request or headers")
				}
				mr, err := r.MultipartReader()
				if err != nil {
					t.Error(err)
					return
				}
				p, err := mr.NextPart()
				if err != nil {
					t.Error(err)
					return
				}
				b, err := io.ReadAll(p)
				if err != nil || string(b) != "archive" || p.FormName() != "file" || p.FileName() != "lightspeed-assistant.tgz" || p.Header.Get("Content-Type") != "application/vnd.redhat.rhos-lightspeed.periodic+tar" {
					t.Error("invalid file part")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			cfg := createDefaultConfig().(*Config)
			cfg.ServiceID = "rhos-lightspeed"
			cfg.Endpoint = srv.URL
			id, err := postArchive(context.Background(), srv.Client(), cfg, credentials{auth: "synthetic-auth", clusterID: "test-cluster"}, bytes.NewReader([]byte("archive")))
			if tc.status == 202 {
				require.NoError(t, err)
				require.Equal(t, tc.id, id)
			} else {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "synthetic-auth")
				require.Equal(t, tc.permanent, consumererror.IsPermanent(err))
			}
		})
	}
}
