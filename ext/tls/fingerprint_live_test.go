//go:build integration

package tls

import (
	"context"
	json "encoding/json/v2"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type livePeetAllResponse struct {
	HTTPVersion string `json:"http_version"`
	UserAgent   string `json:"user_agent"`
	TLS         struct {
		TLSVersionNegotiated string   `json:"tls_version_negotiated"`
		Ciphers              []string `json:"ciphers"`
		JA3                  string   `json:"ja3"`
		JA3Hash              string   `json:"ja3_hash"`
		JA4                  string   `json:"ja4"`
		PeetPrint            string   `json:"peetprint"`
		PeetPrintHash        string   `json:"peetprint_hash"`
	} `json:"tls"`
	HTTP2 struct {
		AkamaiFingerprint     string `json:"akamai_fingerprint"`
		AkamaiFingerprintHash string `json:"akamai_fingerprint_hash"`
		SentFrames            []struct {
			FrameType string   `json:"frame_type"`
			Headers   []string `json:"headers"`
		} `json:"sent_frames"`
	} `json:"http2"`
}

func TestLiveFingerprintChrome150(t *testing.T) {
	if os.Getenv("ANANSI_LIVE_FP") != "1" {
		t.Skip("skipping live fingerprint integration test; set ANANSI_LIVE_FP=1 to enable")
	}

	dl := NewDownloader(
		WithProfile(ProfileChrome150),
		WithRequestTimeout(15*time.Second),
	)
	defer dl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	resp, err := dl.Download(ctx, &anansi.Attempt{
		Request: anansi.NewRequest("https://tls.peet.ws/api/all"),
	})
	if err != nil {
		t.Fatalf("live fingerprint fetch failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}

	var fp livePeetAllResponse
	if err := json.Unmarshal(resp.Body, &fp); err != nil {
		t.Fatalf("unmarshal tls.peet.ws/api/all response: %v", err)
	}

	if !strings.EqualFold(fp.HTTPVersion, "h2") {
		t.Fatalf("expected HTTP/2 (h2), got %q", fp.HTTPVersion)
	}
	if fp.TLS.TLSVersionNegotiated == "" {
		t.Fatal("expected non-empty tls.tls_version_negotiated")
	}
	if fp.TLS.JA4 == "" && fp.TLS.JA3Hash == "" && fp.TLS.PeetPrintHash == "" {
		t.Fatal("expected non-empty TLS ClientHello fingerprint (ja4/ja3_hash/peetprint_hash)")
	}
	if fp.HTTP2.AkamaiFingerprint == "" {
		t.Fatal("expected non-empty http2.akamai_fingerprint")
	}

	// Verify Chrome 150 User-Agent and Sec-CH-UA consistency on the wire.
	if !strings.Contains(fp.UserAgent, "Chrome/150.0.0.0") {
		t.Fatalf("expected Chrome/150.0.0.0 User-Agent, got %q", fp.UserAgent)
	}
	if fp.UserAgent != ProfileChrome150.UserAgent {
		t.Fatalf("wire User-Agent = %q, want %q", fp.UserAgent, ProfileChrome150.UserAgent)
	}

	wantSecCHUA := ProfileChrome150.DefaultHeaders.Get("Sec-Ch-Ua")
	var gotSecCHUA string
	for _, frame := range fp.HTTP2.SentFrames {
		for _, hdr := range frame.Headers {
			name, val, ok := strings.Cut(hdr, ":")
			if !ok {
				continue
			}
			if strings.EqualFold(strings.TrimSpace(name), "sec-ch-ua") {
				gotSecCHUA = strings.TrimSpace(val)
				break
			}
		}
		if gotSecCHUA != "" {
			break
		}
	}
	if gotSecCHUA == "" {
		t.Fatal("expected sec-ch-ua header in HTTP/2 HEADERS frame")
	}
	if gotSecCHUA != wantSecCHUA {
		t.Fatalf("wire sec-ch-ua = %q, want %q", gotSecCHUA, wantSecCHUA)
	}

	t.Logf("Chrome 150 live fingerprint verified: http=%s tls=%s ja4=%s h2=%s sec-ch-ua=%s",
		fp.HTTPVersion, fp.TLS.TLSVersionNegotiated, fp.TLS.JA4, fp.HTTP2.AkamaiFingerprint, gotSecCHUA)
}
