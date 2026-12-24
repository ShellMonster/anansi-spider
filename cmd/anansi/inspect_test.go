package main

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func TestCLIInspectHelpAndFlags(t *testing.T) {
	ctx := context.Background()
	var out, errBuf bytes.Buffer

	if code := run(ctx, []string{"help"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("help exit = %d, stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "inspect") {
		t.Fatalf("root help missing inspect: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run(ctx, []string{"help", "inspect"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("help inspect exit = %d, stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "-kind") {
		t.Fatalf("help inspect missing -kind: %q", out.String())
	}

	// Missing -file and invalid -kind return exit code 2.
	for _, args := range [][]string{
		{"inspect"},
		{"inspect", "-file", "x.jsonl", "-kind", "bogus"},
		{"inspect", "-file", "x.jsonl", "-limit", "-1"},
	} {
		out.Reset()
		errBuf.Reset()
		if code := run(ctx, args, strings.NewReader(""), &out, &errBuf); code != 2 {
			t.Fatalf("run(%v) exit = %d, want 2 (stderr=%s)", args, code, errBuf.String())
		}
	}
}

func TestCLIInspectDLQRedactsCredentials(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "dlq.jsonl")

	rec1 := anansi.DeadLetterRecord{
		ID:       "dl-1",
		Spider:   "shop",
		Request:  anansi.NewRequest("https://alice:secret1@shop.example/p/1"),
		Reason:   "dial failed for https://proxyuser:proxypass@proxy.internal:8080/x",
		Failures: 3,
		FailedAt: time.Now().UTC(),
	}
	line1, err := anansi.MarshalWire(rec1)
	if err != nil {
		t.Fatalf("MarshalWire rec1: %v", err)
	}
	rec2 := anansi.DeadLetterRecord{
		ID:       "dl-2",
		Spider:   "shop",
		Request:  anansi.NewRequest("https://bob:secret2@shop.example/p/2", anansi.WithMethod(http.MethodPost)),
		Reason:   "503",
		Failures: 2,
	}
	line2, err := json.Marshal(rec2, anansi.JSONMarshalOptions())
	if err != nil {
		t.Fatalf("Marshal rec2: %v", err)
	}
	if err := os.WriteFile(path, []byte(string(line1)+"\n"+string(line2)+"\n"), 0o644); err != nil {
		t.Fatalf("write dlq.jsonl: %v", err)
	}

	var out, errBuf bytes.Buffer
	code := run(ctx, []string{"inspect", "-file", path, "-limit", "2"}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("inspect dlq exit = %d, stderr=%s", code, errBuf.String())
	}
	got := out.String()
	for _, want := range []string{"Kind:         dlq", "Records:      2", "v1 (1)", "plain (1)", "503: 1", "REDACTED:REDACTED@shop.example/p/1", "REDACTED:REDACTED@proxy.internal:8080/x"} {
		if !strings.Contains(got, want) {
			t.Fatalf("dlq inspect output missing %q:\n%s", want, got)
		}
	}
	for _, leaked := range []string{"alice", "secret1", "bob", "secret2", "proxyuser", "proxypass"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("dlq inspect output leaked %q:\n%s", leaked, got)
		}
	}
}

func TestCLIInspectCheckpointSinglePrettyWireEnvelope(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "checkpoint.json")

	// Multi-line pretty-printed single WireEnvelope checkpoint (Wave 15A shape).
	cpPayload := map[string]any{
		"checkpoint_id": "cp-42",
		"spider":        "catalog",
		"state":         "paused",
		"saved_at":      time.Now().UTC(),
		"pending": []*anansi.Request{
			anansi.NewRequest("https://user1:pw1@catalog.example/a"),
			anansi.NewRequest("https://user2:pw2@catalog.example/b", anansi.WithTimeout(5*time.Second)),
			anansi.NewRequest("https://user3:pw3@catalog.example/c"),
		},
		"fingerprints": []string{"fp1:aaa", "fp1:bbb"},
	}
	wireBytes, err := anansi.MarshalWire(cpPayload)
	if err != nil {
		t.Fatalf("MarshalWire checkpoint: %v", err)
	}
	// Wrap with newlines/whitespace to ensure single multi-line JSON files work.
	pretty := "{\n  \"v\": 1,\n  \"p\": " + string(wireBytes[len(`{"v":1,"p":`):len(wireBytes)-1]) + "\n}\n"
	if err := os.WriteFile(path, []byte(pretty), 0o644); err != nil {
		t.Fatalf("write checkpoint.json: %v", err)
	}

	var out, errBuf bytes.Buffer
	code := run(ctx, []string{"inspect", "-file", path, "-limit", "2"}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("inspect checkpoint exit = %d, stderr=%s", code, errBuf.String())
	}
	got := out.String()
	for _, want := range []string{"Kind:         checkpoint", "Records:      1", "WireVersion:  v1 (1)", "paused: 1", "pending=3 seen=2", "REDACTED:REDACTED@catalog.example/a", "REDACTED:REDACTED@catalog.example/b", "showing 2 of 3"} {
		if !strings.Contains(got, want) {
			t.Fatalf("checkpoint inspect output missing %q:\n%s", want, got)
		}
	}
	for _, leaked := range []string{"user1", "pw1", "user2", "pw2", "user3", "pw3"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("checkpoint inspect output leaked %q:\n%s", leaked, got)
		}
	}
}

type stubDownloader struct {
	fn func(context.Context, *anansi.Attempt) (*anansi.Response, error)
}

func (s stubDownloader) Download(ctx context.Context, a *anansi.Attempt) (*anansi.Response, error) {
	return s.fn(ctx, a)
}
func (s stubDownloader) Close() error { return nil }

func TestCLIInspectVCRCassetteAndErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	vcrPath := filepath.Join(dir, "api.vcr.jsonl")

	// Generate a real cassette using testkit.OpenCassette.
	c, err := testkit.OpenCassette(vcrPath, testkit.VCRRecord)
	if err != nil {
		t.Fatalf("OpenCassette: %v", err)
	}
	dl := c.Downloader(stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
		code := http.StatusOK
		if strings.Contains(a.Request.URL, "/missing") {
			code = http.StatusNotFound
		}
		return &anansi.Response{StatusCode: code, URL: a.Request.URL, Body: []byte("ok"), Elapsed: 10 * time.Millisecond}, nil
	}})
	if _, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://u:p@api.example.com/ok")}); err != nil {
		t.Fatalf("record /ok: %v", err)
	}
	if _, err := dl.Download(ctx, &anansi.Attempt{Request: anansi.NewRequest("https://api.example.com/missing")}); err != nil {
		t.Fatalf("record /missing: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close cassette: %v", err)
	}

	var out, errBuf bytes.Buffer
	code := run(ctx, []string{"inspect", "-file", vcrPath, "-kind", "vcr"}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("inspect vcr exit = %d, stderr=%s", code, errBuf.String())
	}
	got := out.String()
	for _, want := range []string{"Kind:         vcr", "Records:      2", "WireVersion:  v1 (2)", "HTTP 200: 1", "HTTP 404: 1", "REDACTED:REDACTED@api.example.com/ok"} {
		if !strings.Contains(got, want) {
			t.Fatalf("vcr inspect output missing %q:\n%s", want, got)
		}
	}

	// Synthetic unredacted VCR JSON on stdin must still be redacted by inspect.
	out.Reset()
	errBuf.Reset()
	rawUnscrubbed := `{"v":1,"p":{"key":"fp1:abc","method":"GET","request_url":"https://rawuser:rawpass@host.test/a","status_code":200}}` + "\n"
	if code := run(ctx, []string{"inspect", "-file", "-"}, strings.NewReader(rawUnscrubbed), &out, &errBuf); code != 0 {
		t.Fatalf("inspect stdin exit = %d, stderr=%s", code, errBuf.String())
	}
	if strings.Contains(out.String(), "rawuser") || strings.Contains(out.String(), "rawpass") {
		t.Fatalf("inspect stdin leaked raw credentials:\n%s", out.String())
	}

	// Invalid, empty, unsupported wire version, and oversized files must fail cleanly.
	errorCases := []struct {
		name string
		args []string
		in   string
	}{
		{"empty input", []string{"inspect", "-file", "-"}, "   \n"},
		{"malformed json", []string{"inspect", "-file", "-"}, "{bad-json\n"},
		{"unsupported wire version", []string{"inspect", "-file", "-"}, `{"v":99,"p":{"key":"fp1:x","status_code":200}}`},
		{"unrecognized schema", []string{"inspect", "-file", "-"}, `{"foo":"bar"}`},
		{"explicit kind mismatch", []string{"inspect", "-file", "-", "-kind", "checkpoint"}, `{"id":"dl-1","spider":"shop","request":{"url":"https://example.com"}}`},
		{"oversized input", []string{"inspect", "-file", "-", "-max-bytes", "32"}, strings.Repeat("a", 64)},
		{"missing file", []string{"inspect", "-file", filepath.Join(dir, "does-not-exist.jsonl")}, ""},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			out.Reset()
			errBuf.Reset()
			if code := run(ctx, tc.args, strings.NewReader(tc.in), &out, &errBuf); code != 1 {
				t.Fatalf("case %q exit = %d, want 1 (stdout=%s stderr=%s)", tc.name, code, out.String(), errBuf.String())
			}
		})
	}
}
