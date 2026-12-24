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

type peetFingerprintResponse struct {
	HTTPVersion string `json:"http_version"`
	TLS         struct {
		TLSVersionNegotiated string `json:"tls_version_negotiated"`
		JA4                  string `json:"ja4"`
	} `json:"tls"`
	HTTP2 struct {
		AkamaiFingerprint string `json:"akamai_fingerprint"`
	} `json:"http2"`
}

func TestLiveFingerprintPeetWS(t *testing.T) {
	if os.Getenv("ANANSI_TEST_LIVE_TLS") != "1" {
		t.Skip("skipping live TLS fingerprint integration test; set ANANSI_TEST_LIVE_TLS=1 to enable")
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

	var fp peetFingerprintResponse
	if err := json.Unmarshal(resp.Body, &fp); err != nil {
		t.Fatalf("unmarshal tls.peet.ws response: %v", err)
	}
	if !strings.EqualFold(fp.HTTPVersion, "h2") {
		t.Fatalf("expected negotiated HTTP/2 (h2), got %q", fp.HTTPVersion)
	}
	if fp.TLS.TLSVersionNegotiated != "772" && !strings.Contains(fp.TLS.TLSVersionNegotiated, "1.3") {
		t.Fatalf("expected TLS 1.3 (772), got %q", fp.TLS.TLSVersionNegotiated)
	}
	if fp.TLS.JA4 == "" {
		t.Fatal("expected non-empty JA4 fingerprint")
	}
	if fp.HTTP2.AkamaiFingerprint == "" {
		t.Fatal("expected non-empty HTTP/2 Akamai fingerprint")
	}
	t.Logf("live fingerprint verified: http=%s tls=%s ja4=%s h2=%s",
		fp.HTTPVersion, fp.TLS.TLSVersionNegotiated, fp.TLS.JA4, fp.HTTP2.AkamaiFingerprint)
}
