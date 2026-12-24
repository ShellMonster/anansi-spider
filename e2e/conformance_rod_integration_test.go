//go:build integration

package e2e_test

import (
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func TestE2EConformance_RodDownloaderSecurity(t *testing.T) {
	// Skip cleanly before capturing baseline if Chromium is unavailable.
	_ = discoverChromium(t)
	baseline := testkit.BaselineGoroutines()

	t.Run("BrowserSecurityConformance", func(t *testing.T) {
		testkit.RunDownloaderSecurityConformance(t, testkit.DownloaderConformanceOptions{
			BrowserDOM:    true,
			SkipStreaming: true,
			NewNormal: func(t *testing.T, maxBodyBytes int64, truncate bool) anansi.Downloader {
				dl := arod.NewRenderDownloader(rodTestOptions(t,
					arod.WithMaxBodyBytes(maxBodyBytes),
					arod.WithTruncateOnMaxBody(truncate),
				)...)
				t.Cleanup(func() { _ = dl.Close() })
				return dl
			},
			NewSSRFHardened: func(t *testing.T) anansi.Downloader {
				sd := anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))
				dl := arod.NewRenderDownloader(rodTestOptions(t,
					arod.WithSafeDialer(sd),
				)...)
				t.Cleanup(func() { _ = dl.Close() })
				return dl
			},
			NewRedirectSSRFDownloader: func(t *testing.T) anansi.Downloader {
				sd := anansi.NewSafeDialer(
					anansi.WithAllowLoopback(true),
					anansi.WithBlockPrivateHostSuffixes(true),
				)
				dl := arod.NewRenderDownloader(rodTestOptions(t,
					arod.WithSafeDialer(sd),
				)...)
				t.Cleanup(func() { _ = dl.Close() })
				return dl
			},
		})
	})

	testkit.AssertNoGoroutineLeak(t, baseline, 4, 5*time.Second)
}
