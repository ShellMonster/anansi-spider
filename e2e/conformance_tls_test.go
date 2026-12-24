package e2e_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	atls "github.com/ShellMonster/anansi-spider/ext/tls"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func TestE2EConformance_TLSDownloaderSecurity(t *testing.T) {
	baseline := testkit.BaselineGoroutines()

	t.Run("SecurityConformanceSuite", func(t *testing.T) {
		testkit.RunDownloaderSecurityConformance(t, testkit.DownloaderConformanceOptions{
			NewNormal: func(t *testing.T, maxBodyBytes int64, truncate bool) anansi.Downloader {
				dl := atls.NewDownloader(
					atls.WithMaxBodyBytes(maxBodyBytes),
					atls.WithTruncateOnMaxBody(truncate),
					atls.WithRequestTimeout(10*time.Second),
				)
				t.Cleanup(func() { _ = dl.Close() })
				return dl
			},
			NewSSRFHardened: func(t *testing.T) anansi.Downloader {
				sd := anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))
				dl := atls.NewDownloader(
					atls.WithSafeDialer(sd),
					atls.WithRequestTimeout(5*time.Second),
				)
				t.Cleanup(func() { _ = dl.Close() })
				return dl
			},
			NewRedirectSSRFDownloader: func(t *testing.T) anansi.Downloader {
				sd := anansi.NewSafeDialer(
					anansi.WithAllowLoopback(true),
					anansi.WithBlockPrivateHostSuffixes(true),
				)
				dl := atls.NewDownloader(
					atls.WithSafeDialer(sd),
					atls.WithRequestTimeout(5*time.Second),
				)
				t.Cleanup(func() { _ = dl.Close() })
				return dl
			},
		})
	})

	t.Run("ChainedEncodingBombAndTargetIPSSRF", func(t *testing.T) {
		chaos := testkit.NewChaosServer(t)

		// Chained 5-layer gzip encoding bomb MUST be rejected cleanly.
		dlNormal := atls.NewDownloader(
			atls.WithMaxBodyBytes(1<<20),
			atls.WithRequestTimeout(5*time.Second),
		)
		defer dlNormal.Close()

		resp, err := dlNormal.Download(context.Background(), &anansi.Attempt{
			Request:    anansi.NewRequest(chaos.URL() + "/chained-gzip"),
			AttemptNum: 1,
		})
		if resp != nil {
			_ = resp.Close()
		}
		if err == nil {
			t.Fatal("expected chained 5-layer Content-Encoding bomb to be rejected by ext/tls")
		}

		// WithBlockPrivateIPs + TargetIP override targeting private/IMDS IP MUST fail closed.
		dlSafe := atls.NewDownloader(
			atls.WithBlockPrivateIPs(true),
			atls.WithRequestTimeout(5*time.Second),
		)
		defer dlSafe.Close()

		for _, targetIP := range []string{"127.0.0.1:80", "169.254.169.254:80", "[::ffff:127.0.0.1]:80"} {
			r, dlErr := dlSafe.Download(context.Background(), &anansi.Attempt{
				Request:    anansi.NewRequest("http://public.example.com/"),
				TargetIP:   targetIP,
				AttemptNum: 1,
			})
			if r != nil {
				_ = r.Close()
			}
			if !errors.Is(dlErr, anansi.ErrBlockedAddress) {
				t.Fatalf("TargetIP=%q err = %v, want ErrBlockedAddress", targetIP, dlErr)
			}
		}

		// Sanity check normal /ok fetch succeeds after adversarial probes.
		okResp, err := dlNormal.Download(context.Background(), &anansi.Attempt{
			Request:    anansi.NewRequest(chaos.URL() + "/ok"),
			AttemptNum: 1,
		})
		if err != nil {
			t.Fatalf("normal /ok fetch failed: %v", err)
		}
		defer okResp.Close()
		if okResp.StatusCode != http.StatusOK || okResp.Text() != "ok" {
			t.Fatalf("/ok got status=%d body=%q", okResp.StatusCode, okResp.Text())
		}
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 3*time.Second)
}
