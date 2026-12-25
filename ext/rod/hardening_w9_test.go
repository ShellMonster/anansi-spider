package rod

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-rod/rod/lib/proto"
)

func TestW9_UpstreamHTTPConnectTarpit_ContextCancelAndClose(t *testing.T) {
	sd := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))

	startTarpit := func(t *testing.T) (addr string, acceptedCh <-chan struct{}, eofCh <-chan struct{}, cleanup func()) {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tarpit: %v", err)
		}
		acc := make(chan struct{}, 4)
		eof := make(chan struct{}, 4)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				acc <- struct{}{}
				wg.Add(1)
				go func(conn net.Conn) {
					defer wg.Done()
					defer conn.Close()
					buf := make([]byte, 512)
					for {
						if _, err := conn.Read(buf); err != nil {
							eof <- struct{}{}
							return
						}
					}
				}(c)
			}
		}()
		return ln.Addr().String(), acc, eof, func() {
			_ = ln.Close()
			wg.Wait()
		}
	}

	t.Run("ContextCancel", func(t *testing.T) {
		tarpitAddr, acc, eof, stopTarpit := startTarpit(t)
		defer stopTarpit()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "http://" + tarpitAddr})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		defer gp.Close()

		upURL, _ := url.Parse("http://" + tarpitAddr)
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := gp.dialViaUpstreamHTTPConnect(ctx, upURL, "127.0.0.1:443")
			errCh <- err
		}()

		select {
		case <-acc:
		case <-time.After(2 * time.Second):
			t.Fatal("tarpit did not receive connection")
		}
		cancel()

		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("expected error when canceling tarpit HTTP CONNECT")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("dialViaUpstreamHTTPConnect hung after ctx cancel")
		}

		select {
		case <-eof:
		case <-time.After(2 * time.Second):
			t.Fatal("tarpit did not observe EOF after ctx cancel (FD leak)")
		}

		gp.mu.Lock()
		remaining := len(gp.conns)
		gp.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("tracked conns = %d, want 0 after failed handshake", remaining)
		}
	})

	t.Run("FallbackDeadline", func(t *testing.T) {
		tarpitAddr, _, eof, stopTarpit := startTarpit(t)
		defer stopTarpit()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "http://" + tarpitAddr})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		defer gp.Close()
		gp.handshakeTimeout = 150 * time.Millisecond

		upURL, _ := url.Parse("http://" + tarpitAddr)
		start := time.Now()
		_, err = gp.dialViaUpstreamHTTPConnect(context.Background(), upURL, "127.0.0.1:443")
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected timeout error from fallback deadline")
		}
		if elapsed > 2*time.Second {
			t.Fatalf("fallback deadline took %v, expected < 2s", elapsed)
		}
		select {
		case <-eof:
		case <-time.After(2 * time.Second):
			t.Fatal("tarpit did not observe EOF after fallback deadline")
		}
	})

	t.Run("GuardProxyCloseInterrupts", func(t *testing.T) {
		tarpitAddr, acc, eof, stopTarpit := startTarpit(t)
		defer stopTarpit()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "http://" + tarpitAddr})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		gp.handshakeTimeout = 10 * time.Second

		upURL, _ := url.Parse("http://" + tarpitAddr)
		errCh := make(chan error, 1)
		go func() {
			_, err := gp.dialViaUpstreamHTTPConnect(context.Background(), upURL, "127.0.0.1:443")
			errCh <- err
		}()

		select {
		case <-acc:
		case <-time.After(2 * time.Second):
			t.Fatal("tarpit did not accept connection")
		}

		start := time.Now()
		_ = gp.Close()

		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("expected error when ssrfGuardProxy closed mid-handshake")
			}
			if time.Since(start) > 2*time.Second {
				t.Fatalf("Close took too long to interrupt handshake: %v", time.Since(start))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("dialViaUpstreamHTTPConnect hung after ssrfGuardProxy.Close()")
		}

		select {
		case <-eof:
		case <-time.After(2 * time.Second):
			t.Fatal("tarpit did not observe EOF after ssrfGuardProxy.Close()")
		}
	})

	t.Run("SuccessClearsDeadlineAndUntracks", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen mock CONNECT proxy: %v", err)
		}
		defer ln.Close()

		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			br := bufio.NewReader(c)
			if _, err := http.ReadRequest(br); err != nil {
				return
			}
			_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			time.Sleep(180 * time.Millisecond)
			_, _ = io.WriteString(c, "pong")
		}()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "http://" + ln.Addr().String()})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		defer gp.Close()
		gp.handshakeTimeout = 100 * time.Millisecond

		upURL, _ := url.Parse("http://" + ln.Addr().String())
		conn, err := gp.dialViaUpstreamHTTPConnect(context.Background(), upURL, "127.0.0.1:443")
		if err != nil {
			t.Fatalf("dialViaUpstreamHTTPConnect failed: %v", err)
		}
		defer conn.Close()

		gp.mu.Lock()
		remaining := len(gp.conns)
		gp.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("tracked conns = %d, want 0 after successful handshake", remaining)
		}

		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatalf("post-handshake read failed (deadline not cleared?): %v", err)
		}
		if string(buf) != "pong" {
			t.Fatalf("got %q, want pong", string(buf))
		}
	})
}

func TestW9_UpstreamSOCKS5Tarpit_ContextCancelAndClose(t *testing.T) {
	sd := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))

	startSOCKS5Tarpit := func(t *testing.T, stage string) (addr string, readyCh <-chan struct{}, eofCh <-chan struct{}, stop func()) {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen socks5 tarpit: %v", err)
		}
		ready := make(chan struct{}, 4)
		eof := make(chan struct{}, 4)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				wg.Add(1)
				go func(conn net.Conn) {
					defer wg.Done()
					defer conn.Close()
					if stage == "greeting" {
						ready <- struct{}{}
					} else {
						var g [3]byte
						if _, err := io.ReadFull(conn, g[:]); err != nil {
							eof <- struct{}{}
							return
						}
						_, _ = conn.Write([]byte{0x05, 0x00})
						if stage == "connect" {
							ready <- struct{}{}
						} else if stage == "skip" {
							// Read CONNECT header + domain + port then send partial reply header and stall during io.CopyN.
							var h [5]byte
							if _, err := io.ReadFull(conn, h[:]); err != nil {
								eof <- struct{}{}
								return
							}
							rest := make([]byte, int(h[4])+2)
							if _, err := io.ReadFull(conn, rest); err != nil {
								eof <- struct{}{}
								return
							}
							// Send 4-byte IPv4 reply header, withhold the 6-byte addr+port payload.
							_, _ = conn.Write([]byte{0x05, 0x00, 0x00, 0x01})
							ready <- struct{}{}
						}
					}
					buf := make([]byte, 256)
					for {
						if _, err := conn.Read(buf); err != nil {
							eof <- struct{}{}
							return
						}
					}
				}(c)
			}
		}()
		return ln.Addr().String(), ready, eof, func() {
			_ = ln.Close()
			wg.Wait()
		}
	}

	t.Run("GreetingContextCancel", func(t *testing.T) {
		addr, ready, eof, stop := startSOCKS5Tarpit(t, "greeting")
		defer stop()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "socks5://" + addr})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		defer gp.Close()

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := gp.dialViaUpstreamSOCKS5(ctx, "127.0.0.1:443")
			errCh <- err
		}()

		<-ready
		cancel()

		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("expected error when canceling SOCKS5 greeting tarpit")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("dialViaUpstreamSOCKS5 hung after ctx cancel")
		}
		select {
		case <-eof:
		case <-time.After(2 * time.Second):
			t.Fatal("SOCKS5 tarpit did not observe EOF")
		}
	})

	t.Run("ConnectFallbackDeadline", func(t *testing.T) {
		addr, _, eof, stop := startSOCKS5Tarpit(t, "connect")
		defer stop()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "socks5://" + addr})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		defer gp.Close()
		gp.handshakeTimeout = 150 * time.Millisecond

		start := time.Now()
		_, err = gp.dialViaUpstreamSOCKS5(context.Background(), "127.0.0.1:443")
		if err == nil {
			t.Fatal("expected fallback timeout error during SOCKS5 CONNECT")
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("SOCKS5 fallback deadline took %v", time.Since(start))
		}
		select {
		case <-eof:
		case <-time.After(2 * time.Second):
			t.Fatal("SOCKS5 tarpit did not observe EOF after timeout")
		}
	})

	t.Run("CopyNSkipGuardProxyClose", func(t *testing.T) {
		addr, ready, eof, stop := startSOCKS5Tarpit(t, "skip")
		defer stop()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "socks5://" + addr})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		gp.handshakeTimeout = 10 * time.Second

		errCh := make(chan error, 1)
		go func() {
			_, err := gp.dialViaUpstreamSOCKS5(context.Background(), "127.0.0.1:443")
			errCh <- err
		}()

		<-ready
		_ = gp.Close()

		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("expected error when closing guard proxy during SOCKS5 io.CopyN")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("dialViaUpstreamSOCKS5 hung in io.CopyN after Close()")
		}
		select {
		case <-eof:
		case <-time.After(2 * time.Second):
			t.Fatal("SOCKS5 tarpit did not observe EOF after Close()")
		}
	})

	t.Run("SuccessClearsDeadlineAndUntracks", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen mock socks5: %v", err)
		}
		defer ln.Close()

		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			var g [3]byte
			if _, err := io.ReadFull(c, g[:]); err != nil {
				return
			}
			_, _ = c.Write([]byte{0x05, 0x00})
			var h [5]byte
			if _, err := io.ReadFull(c, h[:]); err != nil {
				return
			}
			rest := make([]byte, int(h[4])+2)
			if _, err := io.ReadFull(c, rest); err != nil {
				return
			}
			_, _ = c.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x01, 0xbb})
			time.Sleep(180 * time.Millisecond)
			_, _ = io.WriteString(c, "ok")
		}()

		gp, err := newSSRFGuardProxy(sd, &proxyConfig{Server: "socks5://" + ln.Addr().String()})
		if err != nil {
			t.Fatalf("newSSRFGuardProxy: %v", err)
		}
		defer gp.Close()
		gp.handshakeTimeout = 100 * time.Millisecond

		conn, err := gp.dialViaUpstreamSOCKS5(context.Background(), "127.0.0.1:443")
		if err != nil {
			t.Fatalf("dialViaUpstreamSOCKS5 failed: %v", err)
		}
		defer conn.Close()

		gp.mu.Lock()
		remaining := len(gp.conns)
		gp.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("tracked conns = %d, want 0 after SOCKS5 handshake", remaining)
		}

		buf := make([]byte, 2)
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatalf("post-handshake read failed: %v", err)
		}
		if string(buf) != "ok" {
			t.Fatalf("got %q, want ok", string(buf))
		}
	})
}

func makeEventLoader(t *testing.T, payload any) func(proto.Event) bool {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return func(ev proto.Event) bool {
		return json.Unmarshal(raw, ev) == nil
	}
}

func TestW9_PageSessionCrashEventsAndWaitFastFail(t *testing.T) {
	newSess := func() *rodPageSession {
		return &rodPageSession{
			sessionID: "sess-1",
			targetID:  "target-1",
			crashCh:   make(chan struct{}),
		}
	}

	t.Run("InspectorTargetCrashed", func(t *testing.T) {
		s := newSess()
		// Unrelated session is ignored.
		if s.handleCrashNotification("sess-other", "Inspector.targetCrashed", makeEventLoader(t, proto.InspectorTargetCrashed{})) {
			t.Fatal("unrelated Inspector.targetCrashed should be ignored")
		}
		if s.pageCrashErr() != nil {
			t.Fatalf("unexpected crashErr: %v", s.pageCrashErr())
		}

		// Matching session triggers ErrPageCrashed and closes crashCh.
		if !s.handleCrashNotification("sess-1", "Inspector.targetCrashed", makeEventLoader(t, proto.InspectorTargetCrashed{})) {
			t.Fatal("matching Inspector.targetCrashed should be handled")
		}
		if !errors.Is(s.pageCrashErr(), ErrPageCrashed) {
			t.Fatalf("crashErr = %v, want ErrPageCrashed", s.pageCrashErr())
		}
		select {
		case <-s.CrashCh():
		default:
			t.Fatal("crashCh was not closed")
		}
	})

	t.Run("TargetDetachedBySessionID", func(t *testing.T) {
		s := newSess()
		// Unrelated session/target ignored.
		if s.handleCrashNotification("", "Target.detachedFromTarget", makeEventLoader(t, proto.TargetDetachedFromTarget{
			SessionID: "sess-other",
			TargetID:  "target-other",
		})) {
			t.Fatal("unrelated Target.detachedFromTarget should be ignored")
		}

		if !s.handleCrashNotification("", "Target.detachedFromTarget", makeEventLoader(t, proto.TargetDetachedFromTarget{
			SessionID: "sess-1",
		})) {
			t.Fatal("matching Target.detachedFromTarget should be handled")
		}
		if !errors.Is(s.CrashErr(), ErrPageCrashed) {
			t.Fatalf("CrashErr = %v, want ErrPageCrashed", s.CrashErr())
		}
	})

	t.Run("TargetDetachedByTargetID", func(t *testing.T) {
		s := newSess()
		if !s.handleCrashNotification("", "Target.detachedFromTarget", makeEventLoader(t, proto.TargetDetachedFromTarget{
			TargetID: "target-1",
		})) {
			t.Fatal("matching Target.detachedFromTarget by TargetID should be handled")
		}
		if !errors.Is(s.CrashErr(), ErrPageCrashed) {
			t.Fatalf("CrashErr = %v, want ErrPageCrashed", s.CrashErr())
		}
	})

	t.Run("TargetCrashedByTargetID", func(t *testing.T) {
		s := newSess()
		if !s.handleCrashNotification("", "Target.targetCrashed", makeEventLoader(t, proto.TargetTargetCrashed{
			TargetID:  "target-1",
			Status:    "crashed",
			ErrorCode: 11,
		})) {
			t.Fatal("matching Target.targetCrashed should be handled")
		}
		if !errors.Is(s.CrashErr(), ErrPageCrashed) {
			t.Fatalf("CrashErr = %v, want ErrPageCrashed", s.CrashErr())
		}
	})

	t.Run("WithCrashCancelAndRenderWait", func(t *testing.T) {
		s := newSess()
		cctx, cancel := s.withCrashCancel(context.Background())
		defer cancel()

		waitErrCh := make(chan error, 1)
		go func() {
			waitErrCh <- waitWithContextOrCancel(context.Background(), 10*time.Second, s.CrashCh())
		}()

		s.recordCrash("boom")

		select {
		case <-cctx.Done():
		case <-time.After(time.Second):
			t.Fatal("withCrashCancel did not cancel derived context")
		}
		select {
		case err := <-waitErrCh:
			if !errors.Is(err, ErrPageCrashed) {
				t.Fatalf("waitWithContextOrCancel err = %v, want ErrPageCrashed", err)
			}
		case <-time.After(time.Second):
			t.Fatal("waitWithContextOrCancel did not fast-fail on crashCh")
		}
	})
}

func TestW9_BoundedFetchDispatchConcurrency(t *testing.T) {
	if got := (&rodPageSession{}).fetchConcurrency(); got != maxConcurrentFetchHandlers {
		t.Fatalf("default fetchConcurrency = %d, want %d", got, maxConcurrentFetchHandlers)
	}

	const limit = 8
	const total = 128

	sem := make(chan struct{}, limit)
	var (
		wg          sync.WaitGroup
		inFlight    atomic.Int32
		maxObserved atomic.Int32
		completed   atomic.Int32
	)

	ctx := context.Background()
	for i := 0; i < total; i++ {
		ok := dispatchBounded(ctx, sem, &wg, func() {
			cur := inFlight.Add(1)
			for {
				prev := maxObserved.Load()
				if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			inFlight.Add(-1)
			completed.Add(1)
		})
		if !ok {
			t.Fatalf("dispatchBounded returned false unexpectedly at i=%d", i)
		}
	}
	wg.Wait()

	if got := completed.Load(); got != total {
		t.Fatalf("completed = %d, want %d", got, total)
	}
	if got := maxObserved.Load(); got > limit {
		t.Fatalf("maxObserved concurrency = %d, exceeded bound %d", got, limit)
	}
	if got := maxObserved.Load(); got < 2 {
		t.Fatalf("maxObserved concurrency = %d, expected concurrent execution", got)
	}

	// Verify context cancellation unblocks when semaphore is full.
	cancelCtx, cancel := context.WithCancel(context.Background())
	releaseCh := make(chan struct{})
	fullSem := make(chan struct{}, 2)
	var fullWG sync.WaitGroup
	for i := 0; i < 2; i++ {
		if !dispatchBounded(cancelCtx, fullSem, &fullWG, func() { <-releaseCh }) {
			t.Fatal("failed to fill semaphore")
		}
	}
	resCh := make(chan bool, 1)
	go func() {
		resCh <- dispatchBounded(cancelCtx, fullSem, &fullWG, func() {})
	}()
	cancel()

	select {
	case ok := <-resCh:
		if ok {
			t.Fatal("expected dispatchBounded to return false on canceled context")
		}
	case <-time.After(time.Second):
		t.Fatal("dispatchBounded blocked after context cancellation")
	}
	close(releaseCh)
	fullWG.Wait()
}

func TestW9_StealthLocaleTimezoneAndMaxUsesDefault(t *testing.T) {
	// 1. Stealth script avoids counter-productive JS prototype over-patching
	// (no webdriver => undefined, no plain-Array fakePlugins, no arrow-function
	// permissions.query/languages wrappers, no hollow chrome.runtime = {}) while
	// preserving a minimal enumerable window.chrome fallback guard.
	for _, forbidden := range []string{
		"Native Client",
		"internal-nacl-plugin",
		"webdriver",
		"fakePlugins",
		"navigator.plugins",
		"permissions.query",
		"Navigator.prototype",
		"navigator.languages",
		"chrome.runtime",
		"runtime:",
	} {
		if strings.Contains(defaultStealthScript, forbidden) {
			t.Fatalf("defaultStealthScript must not contain counter-productive patch %q:\n%s", forbidden, defaultStealthScript)
		}
	}
	if !strings.Contains(defaultStealthScript, "window.chrome") || !strings.Contains(defaultStealthScript, "enumerable: true") {
		t.Fatalf("defaultStealthScript missing enumerable window.chrome guard:\n%s", defaultStealthScript)
	}

	// 2. Locale helpers (now routed via C++ --lang + Emulation.setLocaleOverride + Emulation.setUserAgentOverride).
	if got := buildStealthScript("fr-FR"); got != defaultStealthScript {
		t.Fatalf("buildStealthScript must not inject locale JS getters, got:\n%s", got)
	}
	if got := strings.Join(localeLanguages("fr-FR"), ","); got != "fr-FR,fr" {
		t.Fatalf("localeLanguages(fr-FR) = %q, want fr-FR,fr", got)
	}
	if got := strings.Join(localeLanguages("ja"), ","); got != "ja" {
		t.Fatalf("localeLanguages(ja) = %q, want ja", got)
	}
	if got := normalizeBCP47Locale(" de_DE "); got != "de-DE" {
		t.Fatalf("normalizeBCP47Locale = %q, want de-DE", got)
	}
	if got := toICULocale(" fr-FR "); got != "fr_FR" {
		t.Fatalf("toICULocale = %q, want fr_FR", got)
	}

	// 3. buildChromiumArgs includes --lang=<locale> when Locale is set.
	cfgWithLocale := DefaultConfig()
	cfgWithLocale.Locale = "fr_FR"
	cfgWithLocale.normalize()
	argsWithLocale := buildChromiumArgs(cfgWithLocale, "/tmp/p")
	foundLang := false
	for _, a := range argsWithLocale {
		if a == "--lang=fr-FR" {
			foundLang = true
			break
		}
	}
	if !foundLang {
		t.Fatalf("expected --lang=fr-FR in chromium args, got %v", argsWithLocale)
	}

	cfgNoLocale := DefaultConfig()
	cfgNoLocale.normalize()
	for _, a := range buildChromiumArgs(cfgNoLocale, "/tmp/p") {
		if strings.HasPrefix(a, "--lang=") {
			t.Fatalf("unexpected --lang flag when Locale is empty: %q", a)
		}
	}

	// 4. MaxUsesPerBrowser sensible default (500), while 0 disables recycling.
	if got := DefaultConfig().MaxUsesPerBrowser; got != 500 {
		t.Fatalf("DefaultConfig().MaxUsesPerBrowser = %d, want 500", got)
	}
	dDefault := NewRenderDownloader(withBrowserFactory(&fakeFactory{}))
	defer dDefault.Close()
	if dDefault.cfg.MaxUsesPerBrowser != 500 {
		t.Fatalf("NewRenderDownloader() MaxUsesPerBrowser = %d, want 500", dDefault.cfg.MaxUsesPerBrowser)
	}
	dUnlimited := NewRenderDownloader(withBrowserFactory(&fakeFactory{}), WithMaxUsesPerBrowser(0))
	defer dUnlimited.Close()
	if dUnlimited.cfg.MaxUsesPerBrowser != 0 {
		t.Fatalf("WithMaxUsesPerBrowser(0) = %d, want 0", dUnlimited.cfg.MaxUsesPerBrowser)
	}

	// 5. RenderDownloader forwards Locale, Timezone, and minimal stealth init script to sessionOptions.
	var (
		mu      sync.Mutex
		gotOpts sessionOptions
	)
	factory := &fakeFactory{
		launchFn: func(_ context.Context, id int) (browserDriver, error) {
			return newFakeDriver(id, func(_ context.Context, opts sessionOptions) (pageSession, error) {
				mu.Lock()
				gotOpts = opts
				mu.Unlock()
				return &fakeSession{opts: opts}, nil
			}), nil
		},
	}
	dl := NewRenderDownloader(
		withBrowserFactory(factory),
		WithStealth(true),
		WithLocale("ja-JP"),
		WithTimezone("Asia/Tokyo"),
	)
	defer dl.Close()

	if _, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://example.com/"),
	}); err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotOpts.Locale != "ja-JP" {
		t.Fatalf("sessionOptions.Locale = %q, want ja-JP", gotOpts.Locale)
	}
	if gotOpts.Timezone != "Asia/Tokyo" {
		t.Fatalf("sessionOptions.Timezone = %q, want Asia/Tokyo", gotOpts.Timezone)
	}
	if len(gotOpts.InitScripts) != 1 || gotOpts.InitScripts[0] != defaultStealthScript {
		t.Fatalf("expected minimal stealth init script without JS language getters, got %v", gotOpts.InitScripts)
	}
}
