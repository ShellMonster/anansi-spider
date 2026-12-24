package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	defaultInspectLimit    = 10
	defaultInspectMaxBytes = 64 << 20 // 64 MiB
)

type inspectVCREntry struct {
	Key         string        `json:"key"`
	Method      string        `json:"method"`
	RequestURL  string        `json:"request_url"`
	StatusCode  int           `json:"status_code"`
	ResponseURL string        `json:"response_url,omitempty"`
	Body        []byte        `json:"body,omitempty"`
	Elapsed     time.Duration `json:"elapsed,omitzero"`
	RecordedAt  time.Time     `json:"recorded_at,omitzero"`
}

type inspectCheckpoint struct {
	Spider       string            `json:"spider,omitempty"`
	State        string            `json:"state,omitempty"`
	Status       string            `json:"status,omitempty"`
	Reason       string            `json:"reason,omitempty"`
	Error        string            `json:"error,omitempty"`
	Pending      []*anansi.Request `json:"pending,omitempty"`
	Requests     []*anansi.Request `json:"requests,omitempty"`
	Frontier     jsontext.Value    `json:"frontier,omitempty"`
	Fingerprints []string          `json:"fingerprints,omitempty"`
	Seen         []string          `json:"seen,omitempty"`
	Dedup        jsontext.Value    `json:"dedup,omitempty"`
}

type inspectSummary struct {
	totalRecords int
	kindCounts   map[string]int
	wireVersions map[string]int
	distribution map[string]int
	samples      []string
	totalSamples int
}

func printInspectHelp(w io.Writer) {
	fmt.Fprint(w, `Usage: anansi inspect -file <path|-> [-kind auto|dlq|checkpoint|vcr] [-limit N]

Reads bounded JSONL or single-object WireEnvelope / JSON files (DLQ records,
checkpoints, or testkit VCR cassettes), summarizes wire versions and
status/error distributions, and prints URL-redacted sample entries.

Flags:
  -file string      Path to JSONL or WireEnvelope JSON file ('-' for stdin)
  -kind string      Record kind: auto, dlq, checkpoint, or vcr (default "auto")
  -limit int        Maximum number of sample entries to display (default 10)
  -max-bytes int64  Maximum input bytes to read (default 67108864)
`)
}

func runInspect(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var filePath, kindFlag string
	var limit int
	var maxBytes int64
	fs.StringVar(&filePath, "file", "", "path to JSONL or WireEnvelope JSON file ('-' for stdin)")
	fs.StringVar(&kindFlag, "kind", "auto", "record kind: auto, dlq, checkpoint, or vcr")
	fs.IntVar(&limit, "limit", defaultInspectLimit, "maximum number of sample entries to print")
	fs.Int64Var(&maxBytes, "max-bytes", defaultInspectMaxBytes, "maximum input bytes to read")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	filePath, kind := strings.TrimSpace(filePath), strings.ToLower(strings.TrimSpace(kindFlag))
	if filePath == "" || !slices.Contains([]string{"auto", "dlq", "checkpoint", "vcr"}, kind) || limit < 0 || maxBytes <= 0 {
		fmt.Fprintf(stderr, "anansi inspect: invalid arguments (require -file, -kind in auto|dlq|checkpoint|vcr, -limit>=0, -max-bytes>0)\n")
		return 2
	}
	reader := stdin
	if filePath != "-" {
		f, err := os.Open(filePath)
		if err != nil {
			fmt.Fprintf(stderr, "anansi inspect: open %q: %v\n", filePath, err)
			return 1
		}
		defer f.Close()
		reader = f
	}
	summary, err := inspectReader(ctx, reader, kind, limit, maxBytes)
	if err != nil {
		fmt.Fprintf(stderr, "anansi inspect: %v\n", err)
		return 1
	}
	writeInspectSummary(stdout, summary, limit)
	return 0
}

func inspectReader(ctx context.Context, r io.Reader, wantKind string, limit int, maxBytes int64) (*inspectSummary, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read input: %w", err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("input exceeds maximum inspect size (%d bytes)", maxBytes)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, errors.New("input is empty")
	}
	summary := &inspectSummary{
		kindCounts: make(map[string]int), wireVersions: make(map[string]int), distribution: make(map[string]int),
	}
	dec := jsontext.NewDecoder(bytes.NewReader(trimmed))
	for idx := 1; ; idx++ {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rawVal, err := dec.ReadValue()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("record %d: invalid JSON: %w", idx, err)
		}
		if err := summary.ingestRecord(rawVal, wantKind, limit); err != nil {
			return nil, fmt.Errorf("record %d: %w", idx, err)
		}
	}
	return summary, nil
}

func decodeInspectRecord[T any](raw, payload jsontext.Value, isWire bool) (T, error) {
	if isWire {
		return anansi.UnmarshalWire[T](raw)
	}
	var out T
	return out, json.Unmarshal(payload, &out, anansi.JSONUnmarshalOptions())
}

func (s *inspectSummary) ingestRecord(raw jsontext.Value, wantKind string, limit int) error {
	var envProbe struct {
		Version *int           `json:"v"`
		Payload jsontext.Value `json:"p"`
	}
	if err := json.Unmarshal(raw, &envProbe, anansi.JSONUnmarshalOptions()); err != nil {
		return fmt.Errorf("decode JSON object: %w", err)
	}
	payload, isWire := raw, false
	if envProbe.Version != nil && hasJSONValue(envProbe.Payload) {
		inner, err := anansi.UnmarshalWire[jsontext.Value](raw)
		if err != nil {
			return err
		}
		payload, isWire = inner, true
		s.wireVersions[fmt.Sprintf("v%d", *envProbe.Version)]++
	} else {
		s.wireVersions["plain"]++
	}

	var fields map[string]jsontext.Value
	if err := json.Unmarshal(payload, &fields, anansi.JSONUnmarshalOptions()); err != nil {
		return fmt.Errorf("decode record object: %w", err)
	}
	detected := detectInspectKind(fields)
	kind := wantKind
	if kind == "auto" {
		if detected == "" {
			return errors.New("unrecognized record format (expected dlq, checkpoint, or vcr)")
		}
		kind = detected
	}

	switch kind {
	case "dlq":
		rec, err := decodeInspectRecord[anansi.DeadLetterRecord](raw, payload, isWire)
		if err != nil || rec.Request == nil {
			if err == nil {
				err = errors.New("missing request field")
			}
			return fmt.Errorf("decode dlq record: %w", err)
		}
		s.totalRecords++
		s.kindCounts["dlq"]++
		reason := nonEmpty(redactURLsInText(rec.Reason), "<none>")
		s.distribution[reason]++
		s.addSample(fmt.Sprintf("[dlq] spider=%s method=%s url=%s failures=%d reason=%s",
			nonEmpty(rec.Spider, "-"), normMethod(rec.Request.Method),
			anansi.RedactURL(rec.Request.URL), rec.Failures, reason), limit)

	case "vcr":
		entry, err := decodeInspectRecord[inspectVCREntry](raw, payload, isWire)
		if err != nil {
			return fmt.Errorf("decode vcr record: %w", err)
		}
		if strings.TrimSpace(entry.Key) == "" && strings.TrimSpace(entry.RequestURL) == "" && entry.StatusCode == 0 {
			return errors.New("invalid vcr record: missing key, request_url, and status_code")
		}
		s.totalRecords++
		s.kindCounts["vcr"]++
		s.distribution[fmt.Sprintf("HTTP %d", entry.StatusCode)]++
		reqURL, respURL := anansi.RedactURL(entry.RequestURL), anansi.RedactURL(entry.ResponseURL)
		extra := ""
		if respURL != "" && respURL != reqURL {
			extra = " response_url=" + respURL
		}
		s.addSample(fmt.Sprintf("[vcr] key=%s method=%s status=%d url=%s%s bytes=%d",
			nonEmpty(entry.Key, "-"), normMethod(entry.Method), entry.StatusCode, reqURL, extra, len(entry.Body)), limit)

	case "checkpoint":
		cp, err := decodeInspectRecord[inspectCheckpoint](raw, payload, isWire)
		if err != nil {
			return fmt.Errorf("decode checkpoint record: %w", err)
		}
		if detected != "checkpoint" {
			return errors.New("invalid checkpoint record: missing checkpoint metadata")
		}
		s.totalRecords++
		s.kindCounts["checkpoint"]++
		statusKey := checkpointStatusKey(cp)
		s.distribution[statusKey]++
		reqs := extractCheckpointRequests(cp)
		sample := fmt.Sprintf("[checkpoint] spider=%s state=%s pending=%d seen=%d",
			nonEmpty(cp.Spider, "-"), statusKey, len(reqs), countCheckpointSeen(cp))
		if len(reqs) > 0 {
			sample += " first_url=" + anansi.RedactURL(reqs[0].URL)
		}
		s.addSample(sample, limit)
		for _, r := range reqs[min(1, len(reqs)):] {
			if strings.TrimSpace(r.URL) != "" {
				s.addSample(fmt.Sprintf("[checkpoint:pending] method=%s url=%s",
					normMethod(r.Method), anansi.RedactURL(r.URL)), limit)
			}
		}
	}
	return nil
}

func (s *inspectSummary) addSample(line string, limit int) {
	s.totalSamples++
	if limit > 0 && len(s.samples) < limit {
		s.samples = append(s.samples, line)
	}
}

func detectInspectKind(fields map[string]jsontext.Value) string {
	if hasJSONValue(fields["request"]) {
		return "dlq"
	}
	if hasJSONValue(fields["request_url"]) || hasJSONValue(fields["status_code"]) ||
		(hasJSONValue(fields["key"]) && hasJSONValue(fields["response_headers"])) {
		return "vcr"
	}
	for _, k := range []string{"saved_at", "created_at", "checkpoint_id", "state", "status",
		"pending", "requests", "frontier", "fingerprints", "seen", "dedup", "batch_version"} {
		if hasJSONValue(fields[k]) {
			return "checkpoint"
		}
	}
	return ""
}

func extractCheckpointRequests(cp inspectCheckpoint) []*anansi.Request {
	appendNonNil := func(dst, src []*anansi.Request) []*anansi.Request {
		for _, r := range src {
			if r != nil {
				dst = append(dst, r)
			}
		}
		return dst
	}
	out := appendNonNil(appendNonNil(nil, cp.Pending), cp.Requests)
	if hasJSONValue(cp.Frontier) {
		var list []*anansi.Request
		if json.Unmarshal(cp.Frontier, &list, anansi.JSONUnmarshalOptions()) == nil && len(list) > 0 {
			return appendNonNil(out, list)
		}
		var obj struct {
			Pending  []*anansi.Request `json:"pending"`
			Requests []*anansi.Request `json:"requests"`
		}
		if json.Unmarshal(cp.Frontier, &obj, anansi.JSONUnmarshalOptions()) == nil {
			out = appendNonNil(appendNonNil(out, obj.Pending), obj.Requests)
		}
	}
	return out
}

func countCheckpointSeen(cp inspectCheckpoint) int {
	n := len(cp.Fingerprints) + len(cp.Seen)
	if hasJSONValue(cp.Dedup) {
		var list []string
		if json.Unmarshal(cp.Dedup, &list, anansi.JSONUnmarshalOptions()) == nil {
			n += len(list)
		}
	}
	return n
}

func checkpointStatusKey(cp inspectCheckpoint) string {
	if s := nonEmpty(cp.State, cp.Status); s != "" {
		return s
	}
	if s := strings.TrimSpace(cp.Error); s != "" {
		return "error:" + redactURLsInText(s)
	}
	return nonEmpty(redactURLsInText(cp.Reason), "ok")
}

func writeInspectSummary(w io.Writer, s *inspectSummary, limit int) {
	kindLabel := formatCountMapInline(s.kindCounts)
	if keys := slices.Sorted(maps.Keys(s.kindCounts)); len(keys) == 1 {
		kindLabel = keys[0]
	} else {
		kindLabel = "mixed (" + kindLabel + ")"
	}
	fmt.Fprintf(w, "Kind:         %s\nRecords:      %d\nWireVersion:  %s\nDistribution:\n",
		kindLabel, s.totalRecords, formatCountMapInline(s.wireVersions))
	for _, k := range slices.Sorted(maps.Keys(s.distribution)) {
		fmt.Fprintf(w, "  %s: %d\n", k, s.distribution[k])
	}
	if limit > 0 && len(s.samples) > 0 {
		fmt.Fprintf(w, "Samples (showing %d of %d):\n", len(s.samples), s.totalSamples)
		for i, line := range s.samples {
			fmt.Fprintf(w, "  %d. %s\n", i+1, line)
		}
	}
}

func formatCountMapInline(m map[string]int) string {
	parts := make([]string, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, fmt.Sprintf("%s (%d)", k, m[k]))
	}
	return strings.Join(parts, ", ")
}

func hasJSONValue(v jsontext.Value) bool {
	trimmed := bytes.TrimSpace(v)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func nonEmpty(val, fallback string) string {
	if s := strings.TrimSpace(val); s != "" {
		return s
	}
	return strings.TrimSpace(fallback)
}

func normMethod(m string) string {
	return nonEmpty(strings.ToUpper(strings.TrimSpace(m)), http.MethodGet)
}

func redactURLsInText(s string) string {
	if !strings.Contains(s, "@") {
		return s
	}
	fields, changed := strings.Fields(s), false
	for i, tok := range fields {
		if trimmed := strings.Trim(tok, `"'()[]{}<>,;`); strings.Contains(trimmed, "@") && strings.Contains(trimmed, "://") {
			fields[i], changed = strings.Replace(tok, trimmed, anansi.RedactURL(trimmed), 1), true
		}
	}
	if !changed {
		return s
	}
	return strings.Join(fields, " ")
}
