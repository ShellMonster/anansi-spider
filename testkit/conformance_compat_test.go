package testkit_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type redisStyleProxyPool struct {
	*anansi.MemoryProxyPool
}

func (p *redisStyleProxyPool) Add(_ context.Context, eps ...anansi.ProxyEndpoint) error {
	p.MemoryProxyPool.Add(eps...)
	return nil
}

func (p *redisStyleProxyPool) Remove(_ context.Context, proxyID string) error {
	p.MemoryProxyPool.Remove(proxyID)
	return nil
}

func TestProxyPoolConformanceRedisRemoveSignature(t *testing.T) {
	testkit.RunProxyPoolConformance(t, func(_ *testing.T) anansi.ProxyPool {
		return &redisStyleProxyPool{MemoryProxyPool: anansi.NewMemoryProxyPool(nil)}
	})
}

type utf8TruncatingDownloader struct {
	inner    anansi.Downloader
	truncate bool
}

func (d *utf8TruncatingDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	resp, err := d.inner.Download(ctx, attempt)
	if err != nil || !d.truncate || len(resp.Body) == 0 {
		return resp, err
	}
	// Trim trailing incomplete UTF-8 sequence as ext/rod does for DOM snapshots.
	b := resp.Body
	start := max(0, len(b)-utf8.UTFMax)
	for i := len(b) - 1; i >= start; i-- {
		if utf8.RuneStart(b[i]) {
			if !utf8.FullRune(b[i:]) {
				resp.Body = b[:i]
			}
			break
		}
	}
	return resp, nil
}

func (d *utf8TruncatingDownloader) Close() error {
	return d.inner.Close()
}

func TestDownloaderSecurityConformanceBrowserDOM(t *testing.T) {
	chaos := testkit.NewChaosServer(t)
	resp, err := chaos.Client().Get(chaos.URL() + "/large-html")
	if err != nil {
		t.Fatalf("GET /large-html: %v", err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /large-html: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/large-html status = %d, want 200", resp.StatusCode)
	}
	if len(body) <= 200<<10 {
		t.Fatalf("/large-html len = %d, want > 200 KiB", len(body))
	}
	if !utf8.Valid(body) || !strings.Contains(string(body), "<html>") || !strings.Contains(string(body), "</html>") {
		t.Fatalf("/large-html did not return valid HTML UTF-8 document")
	}

	testkit.RunDownloaderSecurityConformance(t, testkit.DownloaderConformanceOptions{
		SkipStreaming: true,
		BrowserDOM:    true,
		NewNormal: func(_ *testing.T, maxBodyBytes int64, truncate bool) anansi.Downloader {
			return &utf8TruncatingDownloader{
				inner: anansi.NewHTTPDownloader(
					anansi.WithMaxBodyBytes(maxBodyBytes),
					anansi.WithTruncateOnMaxBody(truncate),
					anansi.WithRequestTimeout(5*time.Second),
				),
				truncate: truncate,
			}
		},
		NewSSRFHardened: func(_ *testing.T) anansi.Downloader {
			sd := anansi.NewSafeDialer(anansi.WithBlockPrivateHostSuffixes(true))
			return anansi.NewHTTPDownloader(
				anansi.WithSafeDialer(sd),
				anansi.WithRequestTimeout(3*time.Second),
			)
		},
		NewRedirectSSRFDownloader: func(_ *testing.T) anansi.Downloader {
			sd := anansi.NewSafeDialer(
				anansi.WithAllowLoopback(true),
				anansi.WithBlockPrivateHostSuffixes(true),
			)
			return anansi.NewHTTPDownloader(
				anansi.WithSafeDialer(sd),
				anansi.WithRequestTimeout(3*time.Second),
			)
		},
	})
}
