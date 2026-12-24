package main

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestCLIVersionAndHelp(t *testing.T) {
	ctx := context.Background()

	var out, errBuf bytes.Buffer
	if code := run(ctx, []string{"version"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("version exit = %d, stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "anansi ") {
		t.Fatalf("unexpected version output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run(ctx, []string{"help"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("help exit = %d, stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "replay") {
		t.Fatalf("help output missing replay: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run(ctx, []string{"help", "replay"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("help replay exit = %d, stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "-validate-only") {
		t.Fatalf("help replay missing -validate-only: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run(ctx, []string{"unknown-cmd"}, strings.NewReader(""), &out, &errBuf); code != 2 {
		t.Fatalf("unknown command exit = %d, want 2", code)
	}
}

func TestCLIReplayValidateDedupAndNormalize(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	dlRec := anansi.DeadLetterRecord{
		ID:       "dl-1",
		Spider:   "shop",
		Request:  anansi.NewRequest("https://shop.example/p/1?b=2&a=1", anansi.WithID("orig-id-1")),
		Reason:   "timeout",
		Failures: 3,
		FailedAt: time.Now(),
	}
	dlLine, err := json.Marshal(dlRec)
	if err != nil {
		t.Fatalf("marshal dlRec: %v", err)
	}

	// Canonical duplicate of dlRec wrapped in a WireEnvelope.
	wireRec := anansi.DeadLetterRecord{
		ID:      "dl-2",
		Spider:  "shop",
		Request: anansi.NewRequest("https://SHOP.EXAMPLE:443/p/1?a=1&b=2#frag"),
		Reason:  "timeout",
	}
	wireLine, err := anansi.MarshalWire(wireRec)
	if err != nil {
		t.Fatalf("MarshalWire: %v", err)
	}

	// Another spider's record (to test -spider filter) + a raw Request line.
	otherRec := anansi.DeadLetterRecord{
		ID:      "dl-3",
		Spider:  "news",
		Request: anansi.NewRequest("https://news.example/article/9"),
		Reason:  "503",
	}
	otherLine, err := json.Marshal(otherRec)
	if err != nil {
		t.Fatalf("marshal otherRec: %v", err)
	}

	rawReqLine, err := json.Marshal(anansi.NewRequest("https://shop.example/p/2", anansi.WithID("orig-id-2")))
	if err != nil {
		t.Fatalf("marshal rawReq: %v", err)
	}

	inPath := filepath.Join(dir, "dlq.jsonl")
	content := strings.Join([]string{
		string(dlLine),
		string(wireLine),
		string(otherLine),
		string(rawReqLine),
	}, "\n") + "\n"
	if err := os.WriteFile(inPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write input: %v", err)
	}

	// 1. Validate-only across all lines: 4 valid, 1 duplicate, 3 emitted.
	var out, errBuf bytes.Buffer
	code := run(ctx, []string{"replay", "-input", inPath, "-validate-only"}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("validate-only exit = %d, stderr=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "valid=4 emitted=3 duplicates=1 filtered=0 invalid=0") {
		t.Fatalf("unexpected validate-only summary: %q", out.String())
	}

	// 2. Write normalized JSONL output with -spider=shop and -reset-id=true.
	outPath := filepath.Join(dir, "normalized.jsonl")
	out.Reset()
	errBuf.Reset()
	code = run(ctx, []string{"replay", "-input", inPath, "-spider", "shop", "-output", outPath}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("replay output exit = %d, stderr=%s", code, errBuf.String())
	}

	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read normalized output: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 deduplicated shop request, got %d: %s", len(lines), string(data))
	}
	var gotReq anansi.Request
	if err := json.Unmarshal([]byte(lines[0]), &gotReq); err != nil {
		t.Fatalf("unmarshal normalized request: %v", err)
	}
	if gotReq.ID == "" || gotReq.ID == "orig-id-1" {
		t.Fatalf("expected fresh UUIDv7 Request.ID with -reset-id=true, got %q", gotReq.ID)
	}
	if gotReq.URL != "https://shop.example/p/1?b=2&a=1" {
		t.Fatalf("unexpected normalized URL: %q", gotReq.URL)
	}

	// 3. Write WireEnvelope output with -wire and verify UnmarshalWire round-trip.
	wireOutPath := filepath.Join(dir, "wire.jsonl")
	out.Reset()
	errBuf.Reset()
	code = run(ctx, []string{"replay", "-input", inPath, "-output", wireOutPath, "-wire", "-limit", "2"}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("replay -wire exit = %d, stderr=%s", code, errBuf.String())
	}
	wireData, err := os.ReadFile(wireOutPath)
	if err != nil {
		t.Fatalf("read wire output: %v", err)
	}
	wireLines := strings.Split(strings.TrimSpace(string(wireData)), "\n")
	if len(wireLines) != 2 {
		t.Fatalf("expected 2 wire lines with -limit 2, got %d", len(wireLines))
	}
	for i, wl := range wireLines {
		decoded, err := anansi.UnmarshalWire[*anansi.Request]([]byte(wl))
		if err != nil || decoded == nil || decoded.URL == "" {
			t.Fatalf("wire line %d failed UnmarshalWire: req=%+v err=%v", i, decoded, err)
		}
	}
}

func TestCLIReplayRejectsInvalidLines(t *testing.T) {
	ctx := context.Background()
	input := strings.Join([]string{
		`{"url":"https://ok.example/a"}`,
		`{"url":"ftp://bad-scheme.example/a"}`,
		`{not-valid-json`,
	}, "\n") + "\n"

	var out, errBuf bytes.Buffer
	code := run(ctx, []string{"replay", "-input", "-", "-validate-only"}, strings.NewReader(input), &out, &errBuf)
	if code != 1 {
		t.Fatalf("expected exit 1 on invalid lines, got %d (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "invalid=2") {
		t.Fatalf("expected stderr to log invalid=2, got: %s", errBuf.String())
	}
}

func TestCLIReplayExecuteAgainstHTTPServer(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "replayed:"+r.URL.Path)
	}))
	defer srv.Close()

	dir := t.TempDir()
	inPath := filepath.Join(dir, "dead.jsonl")
	outDir := filepath.Join(dir, "out")

	rec1, _ := json.Marshal(anansi.DeadLetterRecord{
		ID:      "dl-a",
		Spider:  "demo",
		Request: anansi.NewRequest(srv.URL + "/one"),
		Reason:  "502",
	})
	rec2, _ := json.Marshal(anansi.DeadLetterRecord{
		ID:      "dl-b",
		Spider:  "demo",
		Request: anansi.NewRequest(srv.URL + "/two"),
		Reason:  "502",
	})
	if err := os.WriteFile(inPath, []byte(string(rec1)+"\n"+string(rec2)+"\n"), 0o644); err != nil {
		t.Fatalf("write dead.jsonl: %v", err)
	}

	var out, errBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	code := run(ctx, []string{
		"replay",
		"-input", inPath,
		"-execute",
		"-block-private-ips=false",
		"-out-dir", outDir,
		"-concurrency", "2",
		"-timeout", "10s",
	}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("replay -execute exit = %d, stderr=%s", code, errBuf.String())
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("HTTP hits = %d, want 2", got)
	}

	f, err := os.Open(filepath.Join(outDir, "replay_results.jsonl"))
	if err != nil {
		t.Fatalf("open replay_results.jsonl: %v", err)
	}
	defer f.Close()

	var rows []replayResultItem
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var row replayResultItem
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			t.Fatalf("unmarshal replay_results row: %v", err)
		}
		rows = append(rows, row)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan replay_results.jsonl: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("replay_results rows = %d, want 2", len(rows))
	}
	for _, r := range rows {
		if r.StatusCode != http.StatusOK {
			t.Fatalf("unexpected status code in replay result: %+v", r)
		}
	}
}

func TestCLIReplayExecuteBlocksPrivateIPsByDefault(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	inPath := filepath.Join(dir, "dead.jsonl")
	outDir := filepath.Join(dir, "out")

	rec, _ := json.Marshal(anansi.DeadLetterRecord{
		ID:      "dl-private",
		Spider:  "demo",
		Request: anansi.NewRequest(srv.URL + "/secret"),
		Reason:  "502",
	})
	if err := os.WriteFile(inPath, append(rec, '\n'), 0o644); err != nil {
		t.Fatalf("write dead.jsonl: %v", err)
	}

	var out, errBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Default -block-private-ips=true MUST prevent hitting loopback server.
	_ = run(ctx, []string{
		"replay",
		"-input", inPath,
		"-execute",
		"-out-dir", outDir,
		"-concurrency", "1",
		"-timeout", "5s",
	}, strings.NewReader(""), &out, &errBuf)

	if got := hits.Load(); got != 0 {
		t.Fatalf("expected loopback server to receive 0 hits with default -block-private-ips=true, got %d", got)
	}
}

func TestCLIReplayDurationsWireAndPlainJSON(t *testing.T) {
	ctx := context.Background()

	t.Run("wire DLQ record with non-zero Timeout and RenderWait to plain JSONL output", func(t *testing.T) {
		dir := t.TempDir()
		inPath := filepath.Join(dir, "dlq.jsonl")
		outPath := filepath.Join(dir, "replay.jsonl")

		wireRec := anansi.DeadLetterRecord{
			ID:     "dl-dur-1",
			Spider: "shop",
			Request: anansi.NewRequest(
				"https://shop.example/rendered/1",
				anansi.WithTimeout(12*time.Second),
				anansi.WithRenderWait(2500*time.Millisecond),
			),
			Reason:   "timeout",
			Failures: 2,
			FailedAt: time.Now(),
		}
		wireLine, err := anansi.MarshalWire(wireRec)
		if err != nil {
			t.Fatalf("MarshalWire: %v", err)
		}
		if err := os.WriteFile(inPath, append(wireLine, '\n'), 0o644); err != nil {
			t.Fatalf("write dlq.jsonl: %v", err)
		}

		var out, errBuf bytes.Buffer
		code := run(ctx, []string{"replay", "-input", inPath, "-output", outPath}, strings.NewReader(""), &out, &errBuf)
		if code != 0 {
			t.Fatalf("replay exit = %d, want 0 (stderr=%s)", code, errBuf.String())
		}

		data, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatalf("read replay.jsonl: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) != 1 {
			t.Fatalf("expected 1 output line, got %d: %s", len(lines), string(data))
		}
		var got anansi.Request
		if err := json.Unmarshal([]byte(lines[0]), &got, anansi.JSONUnmarshalOptions()); err != nil {
			t.Fatalf("unmarshal replay line: %v", err)
		}
		if got.Timeout != 12*time.Second {
			t.Fatalf("Timeout = %v, want %v", got.Timeout, 12*time.Second)
		}
		if got.RenderWait != 2500*time.Millisecond {
			t.Fatalf("RenderWait = %v, want %v", got.RenderWait, 2500*time.Millisecond)
		}
	})

	t.Run("plain JSON DeadLetterRecord and Request with int-ns and string durations round-trip", func(t *testing.T) {
		dir := t.TempDir()
		inPath := filepath.Join(dir, "mixed.jsonl")
		outPath := filepath.Join(dir, "out.jsonl")
		roundTripPath := filepath.Join(dir, "roundtrip.jsonl")

		lines := []string{
			// DeadLetterRecord with integer-nanosecond durations.
			`{"id":"dl-ns","spider":"shop","request":{"url":"https://shop.example/dl-ns","timeout":5000000000,"render_wait":1500000000},"reason":"503"}`,
			// DeadLetterRecord with string durations.
			`{"id":"dl-str","spider":"shop","request":{"url":"https://shop.example/dl-str","timeout":"5s","render_wait":"750ms"},"reason":"timeout"}`,
			// Raw Request with integer-nanosecond durations.
			`{"url":"https://shop.example/req-ns","timeout":8000000000,"render_wait":2000000000}`,
			// Raw Request with string durations.
			`{"url":"https://shop.example/req-str","timeout":"5s","render_wait":"1.5s"}`,
			// Raw Request with null durations.
			`{"url":"https://shop.example/req-null","timeout":null,"render_wait":null}`,
		}
		if err := os.WriteFile(inPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatalf("write mixed.jsonl: %v", err)
		}

		var out, errBuf bytes.Buffer
		code := run(ctx, []string{"replay", "-input", inPath, "-output", outPath}, strings.NewReader(""), &out, &errBuf)
		if code != 0 {
			t.Fatalf("first pass replay exit = %d, want 0 (stderr=%s)", code, errBuf.String())
		}

		// Round-trip the emitted plain JSONL back through anansi replay.
		out.Reset()
		errBuf.Reset()
		code = run(ctx, []string{"replay", "-input", outPath, "-output", roundTripPath}, strings.NewReader(""), &out, &errBuf)
		if code != 0 {
			t.Fatalf("second pass replay exit = %d, want 0 (stderr=%s)", code, errBuf.String())
		}

		data, err := os.ReadFile(roundTripPath)
		if err != nil {
			t.Fatalf("read roundtrip.jsonl: %v", err)
		}
		outLines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(outLines) != 5 {
			t.Fatalf("expected 5 round-tripped lines, got %d: %s", len(outLines), string(data))
		}

		want := []struct {
			url        string
			timeout    time.Duration
			renderWait time.Duration
		}{
			{"https://shop.example/dl-ns", 5 * time.Second, 1500 * time.Millisecond},
			{"https://shop.example/dl-str", 5 * time.Second, 750 * time.Millisecond},
			{"https://shop.example/req-ns", 8 * time.Second, 2 * time.Second},
			{"https://shop.example/req-str", 5 * time.Second, 1500 * time.Millisecond},
			{"https://shop.example/req-null", 0, 0},
		}
		for i, w := range want {
			var got anansi.Request
			if err := json.Unmarshal([]byte(outLines[i]), &got, anansi.JSONUnmarshalOptions()); err != nil {
				t.Fatalf("line %d unmarshal: %v", i, err)
			}
			if got.URL != w.url || got.Timeout != w.timeout || got.RenderWait != w.renderWait {
				t.Fatalf("line %d = {url:%q timeout:%v renderWait:%v}, want {url:%q timeout:%v renderWait:%v}",
					i, got.URL, got.Timeout, got.RenderWait, w.url, w.timeout, w.renderWait)
			}
		}
	})
}

func TestCLIReplayStreamingLimitAndBodyStreamNormalization(t *testing.T) {
	// 1. -limit must stop scanning immediately without reading trailing malformed lines (F-12).
	ctx := context.Background()
	limitInput := strings.Join([]string{
		`{"url":"https://ok.example/1"}`,
		`{"url":"https://ok.example/2"}`,
		`{trailing-invalid-line-past-limit`,
	}, "\n") + "\n"
	var out, errBuf bytes.Buffer
	code := run(ctx, []string{"replay", "-input", "-", "-validate-only", "-limit", "2"}, strings.NewReader(limitInput), &out, &errBuf)
	if code != 0 {
		t.Fatalf("replay -limit 2 exit = %d, want 0 (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "emitted=2") {
		t.Fatalf("expected emitted=2, got %q", out.String())
	}

	// 2. -execute with BodyStream (body_mode: 1) normalizes to BodyBuffered and reports BodyBytes > 0 (F-12).
	const payload = "streamed-dead-letter-body-payload"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, payload)
	}))
	defer srv.Close()

	dir := t.TempDir()
	inPath := filepath.Join(dir, "stream.jsonl")
	outDir := filepath.Join(dir, "out")
	req := anansi.NewRequest(srv.URL+"/streamed", anansi.WithBodyMode(anansi.BodyStream))
	line, err := json.Marshal(req, anansi.JSONMarshalOptions())
	if err != nil {
		t.Fatalf("marshal stream request: %v", err)
	}
	if err := os.WriteFile(inPath, append(line, '\n'), 0o644); err != nil {
		t.Fatalf("write stream.jsonl: %v", err)
	}

	out.Reset()
	errBuf.Reset()
	code = run(ctx, []string{
		"replay",
		"-input", inPath,
		"-execute",
		"-block-private-ips=false",
		"-out-dir", outDir,
		"-concurrency", "1",
		"-timeout", "10s",
	}, strings.NewReader(""), &out, &errBuf)
	if code != 0 {
		t.Fatalf("replay -execute BodyStream exit = %d, stderr=%s", code, errBuf.String())
	}

	raw, err := os.ReadFile(filepath.Join(outDir, "replay_results.jsonl"))
	if err != nil {
		t.Fatalf("read replay_results.jsonl: %v", err)
	}
	var got replayResultItem
	if err := json.Unmarshal(bytes.TrimSpace(raw), &got); err != nil {
		t.Fatalf("unmarshal replay_results.jsonl: %v", err)
	}
	if got.BodyBytes != len(payload) {
		t.Fatalf("BodyBytes = %d, want %d (BodyStream must normalize to BodyBuffered)", got.BodyBytes, len(payload))
	}
}
