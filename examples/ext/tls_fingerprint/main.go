package main

import (
	"context"
	cryptotls "crypto/tls"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	exttls "github.com/ShellMonster/anansi-spider/ext/tls"
)

const (
	chromeJA3 = "771,4865-4866-4867-49195-49199-49196-49200-52393-52392-49171-49172-156-157-47-53,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513-21,29-23-24,0"
	chromeH2  = "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p"
)

func newDemoTLSServer() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		proto := r.Proto
		tlsVer := "plain"
		if r.TLS != nil {
			tlsVer = cryptotls.VersionName(r.TLS.Version)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"proto":%q,"tls":%q,"ua":%q,"accept":%q}`,
			proto, tlsVer, r.UserAgent(), r.Header.Get("Accept"))
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	return srv
}

func main() {
	// 1. Local HTTPS (HTTP/2 + TLS 1.3) server for custom JA3 + Akamai H2 impersonation.
	tlsSrv := newDemoTLSServer()
	defer tlsSrv.Close()

	// 2. Local plain HTTP server used to demonstrate FallbackDownloader composition.
	plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "plain-http-ok:"+r.URL.Path)
	}))
	defer plainSrv.Close()

	// SafeDialer blocks private/link-local/metadata IPs; opt into loopback only for this local demo.
	safeDialer := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))

	// Custom curl_cffi-grade fingerprint combining JA3 + Akamai HTTP/2 + GREASE.
	customFP := exttls.CustomFingerprint{
		Name:              "chrome_custom_grease",
		JA3:               chromeJA3,
		AkamaiH2:          chromeH2,
		GREASE:            true,
		PermuteExtensions: true,
		HeaderOrder:       []string{"user-agent", "accept", "accept-language"},
		DefaultHeaders: http.Header{
			"User-Agent":      {"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/136.0.0.0"},
			"Accept":          {"application/json,text/html;q=0.9,*/*;q=0.8"},
			"Accept-Language": {"en-US,en;q=0.9"},
		},
	}

	tlsDL := exttls.NewDownloader(
		exttls.WithCustomFingerprint(customFP),
		exttls.WithSafeDialer(safeDialer),
		exttls.WithInsecureSkipVerify(true), // self-signed httptest cert
		exttls.WithCookies(true),
		exttls.WithRequestTimeout(10*time.Second),
	)
	defer tlsDL.Close()
	if err := tlsDL.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "tls downloader init error: %v\n", err)
		os.Exit(1)
	}

	httpDL := anansi.NewHTTPDownloader(
		anansi.WithSafeDialer(safeDialer),
		anansi.WithTLSConfig(&cryptotls.Config{InsecureSkipVerify: true}),
		anansi.WithRequestTimeout(10*time.Second),
	)
	defer httpDL.Close()

	// Composable FallbackDownloader: fall back to stdlib HTTPDownloader on TLS handshake errors.
	fallbackDL, err := anansi.NewFallbackDownloader(
		[]anansi.Downloader{tlsDL, httpDL},
		anansi.WithFallbackWhen(func(_ *anansi.Request, _ *anansi.Response, err error) bool {
			return exttls.IsTLSHandshakeError(err)
		}),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "construct FallbackDownloader: %v\n", err)
		os.Exit(1)
	}

	// SessionPool binds logical sessions to ext/tls pooled clients and evicts them on retirement.
	sessionPool := anansi.NewSessionPool(
		anansi.WithSessionPoolTTL(10*time.Minute),
		anansi.WithSessionMaxErrors(2),
		anansi.WithSessionEvictors(tlsDL),
	)
	defer sessionPool.Close()

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(fallbackDL),
		anansi.WithClientSessionPool(sessionPool),
		anansi.WithClientTimeout(10*time.Second),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "construct client: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Request 1: HTTPS echo using custom JA3 + Akamai H2 + GREASE under a sticky logical session.
	req := anansi.NewRequest(tlsSrv.URL + "/echo")
	if err := req.SetMeta(anansi.SessionIDMetaKey, "demo-session-1"); err != nil {
		fmt.Fprintf(os.Stderr, "set session meta: %v\n", err)
		os.Exit(1)
	}
	resp, err := client.Do(ctx, req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "HTTPS request failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("HTTPS custom JA3+H2 response (%d): %s\n", resp.StatusCode, string(resp.Body))
	_ = resp.Close()

	beforeEvict := tlsDL.PoolStats()
	tlsDL.EvictSession("demo-session-1")
	afterEvict := tlsDL.PoolStats()
	fmt.Printf("ext/tls Session eviction: active clients before=%d after=%d\n",
		beforeEvict.TLSClientPoolSize, afterEvict.TLSClientPoolSize)

	// Request 2: Plain HTTP through the same FallbackDownloader stack.
	plainResp, err := client.Get(ctx, plainSrv.URL+"/health")
	if err != nil {
		fmt.Fprintf(os.Stderr, "plain HTTP request failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("FallbackDownloader HTTP response (%d): %s\n", plainResp.StatusCode, string(plainResp.Body))
	_ = plainResp.Close()
}
