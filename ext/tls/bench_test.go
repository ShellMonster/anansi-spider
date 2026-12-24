package tls

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/pool"
	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func benchCompress(b *testing.B, encoding string, raw []byte) []byte {
	b.Helper()
	var buf bytes.Buffer
	switch encoding {
	case "gzip":
		w := gzip.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
	case "deflate":
		w := zlib.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
	case "br":
		w := brotli.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
	case "zstd":
		w, _ := zstd.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
	}
	return buf.Bytes()
}

func benchmarkDecodeEncoding(b *testing.B, encoding string) {
	raw := []byte(strings.Repeat(`{"id":12345,"title":"Anansi Spider Benchmark Payload","tags":["go","tls","h2"]}`, 64))
	compressed := benchCompress(b, encoding, raw)
	req := anansi.NewRequest("https://example.test/bench")

	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for b.Loop() {
		rawResp := &rawResponse{
			statusCode:    http.StatusOK,
			finalURL:      req.URL,
			headers:       http.Header{"Content-Encoding": {encoding}},
			body:          io.NopCloser(bytes.NewReader(compressed)),
			contentLength: int64(len(compressed)),
		}
		resp, err := buildAnansiResponse(req, http.MethodGet, "", rawResp, defaultMaxBodyBytes, false, pool.Default, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(resp.Body) != len(raw) {
			b.Fatalf("len=%d, want %d", len(resp.Body), len(raw))
		}
	}
}

func BenchmarkDecodeGzip(b *testing.B)    { benchmarkDecodeEncoding(b, "gzip") }
func BenchmarkDecodeDeflate(b *testing.B) { benchmarkDecodeEncoding(b, "deflate") }
func BenchmarkDecodeBrotli(b *testing.B)  { benchmarkDecodeEncoding(b, "br") }
func BenchmarkDecodeZstd(b *testing.B)    { benchmarkDecodeEncoding(b, "zstd") }

func BenchmarkDecodePlainKnownLength(b *testing.B) {
	raw := []byte(strings.Repeat(`{"id":12345,"title":"Anansi Spider Benchmark Payload","tags":["go","tls","h2"]}`, 64))
	req := anansi.NewRequest("https://example.test/bench")

	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for b.Loop() {
		rawResp := &rawResponse{
			statusCode:    http.StatusOK,
			finalURL:      req.URL,
			headers:       http.Header{},
			body:          io.NopCloser(bytes.NewReader(raw)),
			contentLength: int64(len(raw)),
		}
		resp, err := buildAnansiResponse(req, http.MethodGet, "", rawResp, defaultMaxBodyBytes, false, pool.Default, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(resp.Body) != len(raw) {
			b.Fatalf("len=%d, want %d", len(resp.Body), len(raw))
		}
	}
}

func BenchmarkBuildFHTTPRequestGET(b *testing.B) {
	ctx := context.Background()
	req := anansi.NewRequest(
		"https://example.test/items?page=1",
		anansi.WithHeader("X-Trace-Id", "abc123"),
		anansi.WithHeader("Referer", "https://example.test/"),
	)
	profile := ProfileChrome150

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		freq, err := buildFHTTPRequest(ctx, req, nil, http.MethodGet, profile, true)
		if err != nil {
			b.Fatal(err)
		}
		if freq == nil {
			b.Fatal("nil request")
		}
	}
}

func BenchmarkBuildFHTTPRequestPOSTWithBody(b *testing.B) {
	ctx := context.Background()
	body := []byte(`{"query":"anansi","limit":50}`)
	req := anansi.NewRequest(
		"https://example.test/api/search",
		anansi.WithMethod(http.MethodPost),
		anansi.WithBody(body),
		anansi.WithHeader("Content-Type", "application/json"),
		anansi.WithHeader("X-Requested-With", "XMLHttpRequest"),
	)
	profile := ProfileChrome150

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		freq, err := buildFHTTPRequest(ctx, req, nil, http.MethodPost, profile, true)
		if err != nil {
			b.Fatal(err)
		}
		if freq.ContentLength != int64(len(body)) {
			b.Fatalf("ContentLength=%d, want %d", freq.ContentLength, len(body))
		}
	}
}
