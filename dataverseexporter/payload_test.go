package dataverseexporter

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
)

func testTraces() ptrace.Traces {
	return testTracesN(1)
}

// testTracesN builds an n-span batch (one resource, one scope).
func testTracesN(n int) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "lightspeed-agentic-sandbox")
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	for i := 0; i < n; i++ {
		span := spans.AppendEmpty()
		span.SetName("execute_tool")
		span.SetTraceID([16]byte{1})
		span.SetSpanID([8]byte{byte(i + 1)})
	}
	return td
}

// memberNameRe pins the exact AC 3 / spec rule 7 member name format:
// <prefix>traces-<UTC yyyy-mm-ddThh-mm-ss.mmm>-<8 hex>.json
var memberNameRe = regexp.MustCompile(
	`^traces-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3}-[0-9a-f]{8}\.json$`)

// assertMemberName validates the member name against memberNameRe and
// checks the timestamp segment parses as the specified UTC layout.
func assertMemberName(t *testing.T, prefix, name string) {
	t.Helper()
	if !strings.HasPrefix(name, prefix) {
		t.Fatalf("member name %q lacks prefix %q", name, prefix)
	}
	rest := name[len(prefix):]
	if !memberNameRe.MatchString(rest) {
		t.Fatalf("member name %q does not match <prefix>traces-<UTC yyyy-mm-ddThh-mm-ss.mmm>-<8 hex>.json", name)
	}
	ts := rest[len("traces-") : len("traces-")+len("2006-01-02T15-04-05.000")]
	stamp, err := time.Parse("2006-01-02T15-04-05.000", ts)
	if err != nil {
		t.Fatalf("timestamp segment %q does not parse: %v", ts, err)
	}
	if now := time.Now().UTC(); stamp.After(now.Add(time.Minute)) || stamp.Before(now.Add(-time.Hour)) {
		t.Fatalf("timestamp segment %q is not a plausible UTC time (parsed %v)", ts, stamp)
	}
}

func readTarMember(t *testing.T, raw []byte) (name string, content []byte) {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("gzip: %v", err)
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	hdr, err := tr.Next()
	if err != nil {
		t.Fatalf("tar next: %v", err)
	}
	content, err = io.ReadAll(tr)
	if err != nil {
		t.Fatalf("tar read: %v", err)
	}
	if _, err := tr.Next(); err != io.EOF {
		t.Error("expected exactly one tar member")
	}
	return hdr.Name, content
}

func TestBuildPayload(t *testing.T) {
	td := testTraces()
	payload, _, err := buildPayload(td, "agentic-v1/", DefaultMaxPayloadSize)
	if err != nil {
		t.Fatalf("buildPayload: %v", err)
	}
	raw, err := io.ReadAll(payload)
	if err != nil {
		t.Fatal(err)
	}
	gotName, content := readTarMember(t, raw)

	wantJSON, err := (&ptrace.JSONMarshaler{}).MarshalTraces(td)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte{'['}, wantJSON...), ']')
	if !bytes.Equal(content, want) {
		t.Errorf("member content mismatch:\n got: %s\nwant: %s", content, want)
	}
	assertMemberName(t, "agentic-v1/", gotName)
}

func TestBuildPayloadMemberNameUniqueness(t *testing.T) {
	td := testTraces()
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		_, name, err := buildPayload(td, "agentic-v1/", DefaultMaxPayloadSize)
		if err != nil {
			t.Fatal(err)
		}
		if seen[name] {
			t.Fatalf("duplicate member name %q", name)
		}
		seen[name] = true
	}
}

func TestBuildPayloadEmptyTraces(t *testing.T) {
	td := ptrace.NewTraces()
	payload, _, err := buildPayload(td, "", DefaultMaxPayloadSize)
	if err != nil {
		t.Fatalf("buildPayload: %v", err)
	}
	raw, err := io.ReadAll(payload)
	if err != nil {
		t.Fatal(err)
	}
	gotName, content := readTarMember(t, raw)

	wantJSON, err := (&ptrace.JSONMarshaler{}).MarshalTraces(td)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte{'['}, wantJSON...), ']')
	if !bytes.Equal(content, want) {
		t.Errorf("member content mismatch:\n got: %s\nwant: %s", content, want)
	}
	assertMemberName(t, "", gotName)
}

func TestBuildPayloadCompressibleBatch(t *testing.T) {
	td := testTraces()
	td.ResourceSpans().At(0).Resource().Attributes().PutStr("text", strings.Repeat("a", 8192))
	payload, _, err := buildPayload(td, "agentic-v1/", 1024)
	if err != nil || payload.Size() > 1024 {
		t.Fatalf("compressible archive must fit: %v", err)
	}
}

func TestBuildPayloadTooLarge(t *testing.T) {
	td := testTraces()
	payload, _, err := buildPayload(td, "agentic-v1/", 16)
	var tooLarge *errPayloadTooLarge
	if !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want errPayloadTooLarge", err)
	}
	if payload != nil {
		t.Error("expected nil reader on error")
	}
}
