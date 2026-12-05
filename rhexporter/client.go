package rhexporter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"

	"go.opentelemetry.io/collector/consumer/consumererror"
)

type ingressError struct {
	status int
	body   string
}

func (e *ingressError) Error() string { return fmt.Sprintf("ingress HTTP %d: %s", e.status, e.body) }

// Frame the existing archive without making a second full-size copy.
func postArchive(ctx context.Context, client *http.Client, cfg *Config, creds credentials, archive *bytes.Reader) (string, error) {
	var frame bytes.Buffer
	form := multipart.NewWriter(&frame)
	_, err := form.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="file"; filename="lightspeed-assistant.tgz"`}, "Content-Type": {"application/vnd.redhat." + cfg.ServiceID + ".periodic+tar"}})
	if err != nil {
		return "", err
	}
	headerLen := frame.Len()
	if err := form.Close(); err != nil {
		return "", err
	}
	framing := frame.Bytes()
	body := io.MultiReader(bytes.NewReader(framing[:headerLen]), archive, bytes.NewReader(framing[headerLen:]))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Endpoint, body)
	if err != nil {
		return "", err
	}
	req.ContentLength = int64(len(framing) + archive.Len())
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+creds.auth)
	req.Header.Set("User-Agent", "openshift-lightspeed-operator/user-data-collection cluster/"+creds.clusterID)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted {
		var ack struct {
			RequestID string `json:"request_id"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&ack); err != nil {
			return "", nil
		}
		return strings.ReplaceAll(ack.RequestID, creds.auth, "[redacted]"), nil
	}
	// Allow enough lookahead to redact an echoed bearer straddling the log limit.
	const limit = 1024
	b, _ := io.ReadAll(io.LimitReader(resp.Body, int64(limit+len(creds.auth))))
	msg := strings.ReplaceAll(string(b), creds.auth, "[redacted]")
	failure := &ingressError{resp.StatusCode, msg[:min(limit, len(msg))]}
	s := resp.StatusCode
	if s >= 400 && s < 500 && s != 401 && s != 408 && s != 429 {
		return "", consumererror.NewPermanent(failure)
	}
	return "", failure
}
