package tls

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestEvictSessionClearsTargetCookieJarAndPoolOnly(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/set":
			val := r.URL.Query().Get("v")
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: val, Path: "/"})
			_, _ = io.WriteString(w, "set:"+val)
		case "/echo":
			c, err := r.Cookie("sid")
			if err != nil {
				_, _ = io.WriteString(w, "none")
				return
			}
			_, _ = io.WriteString(w, c.Value)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Nil / empty / whitespace safety.
	var nilDL *Downloader
	nilDL.EvictSession("sess-a")

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
	)
	defer dl.Close()

	dl.EvictSession("")
	dl.EvictSession("   ")
	dl.EvictSession("nonexistent")

	mkReq := func(path, sessionID string) *anansi.Request {
		req := anansi.NewRequest(srv.URL + path)
		_ = req.SetMeta(anansi.SessionIDMetaKey, sessionID)
		return req
	}

	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/set?v=alpha", "sess-a")}); err != nil {
		t.Fatalf("set sess-a: %v", err)
	}
	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/set?v=beta", "sess-b")}); err != nil {
		t.Fatalf("set sess-b: %v", err)
	}

	if got := dl.PoolStats().TLSClientPoolSize; got != 2 {
		t.Fatalf("TLSClientPoolSize before evict = %d, want 2", got)
	}
	closedBefore := dl.tlsClient.closedCount.Load()

	// Evict only sess-a; sess-b must stay intact.
	dl.EvictSession("sess-a")

	if got := dl.PoolStats().TLSClientPoolSize; got != 1 {
		t.Fatalf("TLSClientPoolSize after evict(sess-a) = %d, want 1", got)
	}
	if got := dl.tlsClient.closedCount.Load(); got != closedBefore+1 {
		t.Fatalf("closedCount after idle evict = %d, want %d", got, closedBefore+1)
	}
	dl.tlsClient.mu.RLock()
	_, hasPoolIdx := dl.tlsClient.poolBySession["sess-a"]
	_, hasJarIdx := dl.tlsClient.jarsBySession["sess-a"]
	jarCount := len(dl.tlsClient.proxyJars)
	dl.tlsClient.mu.RUnlock()
	if hasPoolIdx || hasJarIdx {
		t.Fatalf("secondary indices still contain sess-a: pool=%v jar=%v", hasPoolIdx, hasJarIdx)
	}
	if jarCount != 1 {
		t.Fatalf("proxyJars len = %d, want 1", jarCount)
	}

	// sess-a cookie jar was evicted, so server sees no cookie.
	respA, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/echo", "sess-a")})
	if err != nil {
		t.Fatalf("echo sess-a after evict: %v", err)
	}
	if string(respA.Body) != "none" {
		t.Fatalf("sess-a cookie after evict = %q, want none", respA.Body)
	}

	// sess-b cookie jar remained untouched.
	respB, err := dl.Download(context.Background(), &anansi.Attempt{Request: mkReq("/echo", "sess-b")})
	if err != nil {
		t.Fatalf("echo sess-b after evict: %v", err)
	}
	if string(respB.Body) != "beta" {
		t.Fatalf("sess-b cookie after evict = %q, want beta", respB.Body)
	}
}

func TestEvictSessionDefersCloseWhileInFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			close(started)
			<-release
			_, _ = io.WriteString(w, "slow-ok")
		case "/fast":
			_, _ = io.WriteString(w, "fast-ok")
		}
	}))
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
	)
	defer dl.Close()

	reqSlow := anansi.NewRequest(srv.URL + "/slow")
	_ = reqSlow.SetMeta(anansi.SessionIDMetaKey, "sess-inflight")

	errCh := make(chan error, 1)
	bodyCh := make(chan string, 1)
	go func() {
		resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: reqSlow})
		if err != nil {
			errCh <- err
			return
		}
		bodyCh <- string(resp.Body)
		errCh <- nil
	}()

	<-started

	// Evict while the request is actively executing on the pooled client.
	closedBefore := dl.tlsClient.closedCount.Load()
	dl.EvictSession("sess-inflight")

	// Pool entry is detached immediately, but the underlying client MUST NOT be
	// closed mid-request while inFlight > 0.
	if got := dl.PoolStats().TLSClientPoolSize; got != 0 {
		t.Fatalf("TLSClientPoolSize after in-flight evict = %d, want 0", got)
	}
	if got := dl.tlsClient.closedCount.Load(); got != closedBefore {
		t.Fatalf("client closed prematurely mid-request: closedCount=%d, want %d", got, closedBefore)
	}

	// A concurrent new request for the same session ID must allocate a fresh
	// client without colliding with the retiring in-flight client.
	reqFast := anansi.NewRequest(srv.URL + "/fast")
	_ = reqFast.SetMeta(anansi.SessionIDMetaKey, "sess-inflight")
	fastResp, err := dl.Download(context.Background(), &anansi.Attempt{Request: reqFast})
	if err != nil {
		t.Fatalf("concurrent fast download failed: %v", err)
	}
	if string(fastResp.Body) != "fast-ok" {
		t.Fatalf("fast body = %q, want fast-ok", fastResp.Body)
	}

	// Unblock the slow request; once it releases, the retired client must close.
	close(release)
	if err := <-errCh; err != nil {
		t.Fatalf("in-flight slow download failed: %v", err)
	}
	if body := <-bodyCh; body != "slow-ok" {
		t.Fatalf("slow body = %q, want slow-ok", body)
	}
	if got := dl.tlsClient.closedCount.Load(); got != closedBefore+1 {
		t.Fatalf("retired in-flight client not closed on release: closedCount=%d, want %d", got, closedBefore+1)
	}
}

func TestEvictSessionWithSessionPoolAndClientSoftBlockRotation(t *testing.T) {
	var seq atomic.Int32
	var seenCookies []string
	var mu sync.Mutex

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := seq.Add(1)
		cookieVal := "none"
		if c, err := r.Cookie("tok"); err == nil {
			cookieVal = c.Value
		}
		mu.Lock()
		seenCookies = append(seenCookies, cookieVal)
		mu.Unlock()

		switch n {
		case 1:
			http.SetCookie(w, &http.Cookie{Name: "tok", Value: "jar-1", Path: "/"})
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "OK-1")
		case 2:
			// HTTP 200 WAF soft-block on the established session.
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "WAF-CHALLENGE-INTERSTITIAL")
		default:
			http.SetCookie(w, &http.Cookie{Name: "tok", Value: "jar-2", Path: "/"})
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "OK-2")
		}
	}))
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
	)
	defer dl.Close()

	sp := anansi.NewSessionPool(anansi.WithSessionEvictors(dl))
	defer sp.Close()

	classify := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if strings.Contains(string(resp.Body), "WAF-CHALLENGE") {
			return anansi.SoftBlock("waf interstitial", anansi.WithSoftBlockStatus(http.StatusOK))
		}
		return nil
	})

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientSessionPool(sp),
		anansi.WithClientMiddlewares(classify),
		anansi.WithClientMaxRetries(2),
		anansi.WithClientRetryBackoff(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	// Call 1 establishes session #1 and stores cookie tok=jar-1.
	r1, err := client.Get(context.Background(), srv.URL+"/page/1")
	if err != nil {
		t.Fatalf("Get #1: %v", err)
	}
	_ = r1.Close()

	// Call 2 reuses session #1 (sends tok=jar-1), gets WAF soft-block,
	// retires session #1 (calling dl.EvictSession), and retries on fresh session #2 (no cookie).
	r2, err := client.Get(context.Background(), srv.URL+"/page/2")
	if err != nil {
		t.Fatalf("Get #2: %v", err)
	}
	body2 := string(r2.Body)
	_ = r2.Close()
	if body2 != "OK-2" {
		t.Fatalf("Get #2 body = %q, want OK-2", body2)
	}

	mu.Lock()
	gotCookies := append([]string(nil), seenCookies...)
	mu.Unlock()

	if len(gotCookies) != 3 {
		t.Fatalf("seenCookies = %v, want 3 requests", gotCookies)
	}
	if gotCookies[0] != "none" || gotCookies[1] != "jar-1" || gotCookies[2] != "none" {
		t.Fatalf("expected [none jar-1 none] across sticky -> soft-block -> evicted rotation, got %v", gotCookies)
	}

	// Only the rotated fresh session's client and cookie jar should remain pooled.
	if got := dl.PoolStats().TLSClientPoolSize; got != 1 {
		t.Fatalf("TLSClientPoolSize after rotation = %d, want 1", got)
	}
	dl.tlsClient.mu.RLock()
	jarsLen := len(dl.tlsClient.proxyJars)
	dl.tlsClient.mu.RUnlock()
	if jarsLen != 1 {
		t.Fatalf("proxyJars len after rotation = %d, want 1", jarsLen)
	}
}

func TestEvictSessionConcurrentRaceStress(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "c", Value: r.URL.Query().Get("s"), Path: "/"})
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	dl := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
		WithMaxPoolSize(16),
	)

	const (
		sessions = 8
		workers  = 8
		iters    = 20
	)

	var wg sync.WaitGroup
	stopEvict := make(chan struct{})

	// Concurrent evictor goroutines continuously retiring sessions while downloads run.
	for e := range 2 {
		wg.Go(func() {
			i := e
			for {
				select {
				case <-stopEvict:
					return
				default:
					dl.EvictSession(fmt.Sprintf("sess-%d", i%sessions))
					i++
					time.Sleep(time.Millisecond)
				}
			}
		})
	}

	// Concurrent download workers across overlapping sessions.
	var dlWg sync.WaitGroup
	for w := range workers {
		dlWg.Go(func() {
			for i := range iters {
				sid := fmt.Sprintf("sess-%d", (w+i)%sessions)
				req := anansi.NewRequest(fmt.Sprintf("%s/item?s=%s", srv.URL, sid))
				_ = req.SetMeta(anansi.SessionIDMetaKey, sid)
				resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
				if err != nil {
					t.Errorf("worker %d iter %d (%s) failed: %v", w, i, sid, err)
					return
				}
				_ = resp.Close()
			}
		})
	}

	dlWg.Wait()
	close(stopEvict)
	wg.Wait()

	if err := dl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := dl.PoolStats().TLSClientPoolSize; got != 0 {
		t.Fatalf("TLSClientPoolSize after Close = %d, want 0", got)
	}
	dl.tlsClient.mu.RLock()
	poolIdxLen := len(dl.tlsClient.poolBySession)
	jarLen := len(dl.tlsClient.proxyJars)
	jarIdxLen := len(dl.tlsClient.jarsBySession)
	dl.tlsClient.mu.RUnlock()
	if poolIdxLen != 0 || jarLen != 0 || jarIdxLen != 0 {
		t.Fatalf("non-empty state after Close: poolIdx=%d jars=%d jarIdx=%d", poolIdxLen, jarLen, jarIdxLen)
	}

	// Sub-scenario: race active downloads + EvictSession + Close simultaneously.
	dl2 := NewDownloader(
		WithInsecureSkipVerify(true),
		WithCookies(true),
		WithMaxPoolSize(16),
	)
	var raceWg sync.WaitGroup
	for w := range workers {
		raceWg.Go(func() {
			for i := range iters {
				sid := fmt.Sprintf("race-sess-%d", (w+i)%sessions)
				req := anansi.NewRequest(fmt.Sprintf("%s/item?s=%s", srv.URL, sid))
				_ = req.SetMeta(anansi.SessionIDMetaKey, sid)
				resp, err := dl2.Download(context.Background(), &anansi.Attempt{Request: req})
				if err == nil && resp != nil {
					_ = resp.Close()
				}
			}
		})
	}
	raceWg.Go(func() {
		for i := range 40 {
			dl2.EvictSession(fmt.Sprintf("race-sess-%d", i%sessions))
			time.Sleep(time.Millisecond)
		}
	})
	raceWg.Go(func() {
		time.Sleep(10 * time.Millisecond)
		_ = dl2.Close()
	})
	raceWg.Wait()
	_ = dl2.Close()

	if got := dl2.PoolStats().TLSClientPoolSize; got != 0 {
		t.Fatalf("dl2 TLSClientPoolSize after racing Close = %d, want 0", got)
	}
	dl2.tlsClient.mu.RLock()
	p2 := len(dl2.tlsClient.poolBySession)
	j2 := len(dl2.tlsClient.proxyJars)
	ji2 := len(dl2.tlsClient.jarsBySession)
	dl2.tlsClient.mu.RUnlock()
	if p2 != 0 || j2 != 0 || ji2 != 0 {
		t.Fatalf("dl2 non-empty state after racing Close: poolIdx=%d jars=%d jarIdx=%d", p2, j2, ji2)
	}
}
