package anansi_test

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// --- P0-1: streamBodyCloser Close()/Read() deadlock & gzip/Response.Close() races ---

func TestP0_1_StreamBodyCloserNoDeadlockOrRaceOnStalledAndGzipStreams(t *testing.T) {
	for _, useGzip := range []bool{false, true} {
		name := "Plain"
		if useGzip {
			name = "Gzip"
		}
		t.Run(name+"_ConcurrentReadAndCloseOnStalledStream", func(t *testing.T) {
			unblockSrv := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if useGzip {
					w.Header().Set("Content-Encoding", "gzip")
				}
				w.WriteHeader(http.StatusOK)
				flusher, _ := w.(http.Flusher)
				if useGzip {
					gz := gzip.NewWriter(w)
					_, _ = gz.Write([]byte("chunk-1\n"))
					_ = gz.Flush()
					if flusher != nil {
						flusher.Flush()
					}
					select {
					case <-r.Context().Done():
					case <-unblockSrv:
					}
					_ = gz.Close()
					return
				}
				_, _ = w.Write([]byte("chunk-1\n"))
				if flusher != nil {
					flusher.Flush()
				}
				select {
				case <-r.Context().Done():
				case <-unblockSrv:
				}
			}))
			defer func() {
				close(unblockSrv)
				srv.Close()
			}()

			// Disable RequestTimeout to prove Close() itself unblocks Read() immediately.
			dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(0))
			defer dl.Close()

			req := anansi.NewRequest(srv.URL, anansi.WithBodyMode(anansi.BodyStream), anansi.WithHeader("Accept-Encoding", "gzip"))
			resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
			if err != nil {
				t.Fatalf("Download failed: %v", err)
			}

			// Read first chunk so stream is active and not at EOF.
			first := make([]byte, 8)
			if _, err := io.ReadFull(resp.BodyStream, first); err != nil {
				t.Fatalf("initial ReadFull failed: %v", err)
			}

			// Launch concurrent blocked Read while another goroutine calls resp.Close().
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				buf := make([]byte, 64)
				_, _ = resp.BodyStream.Read(buf)
			}()

			// Give the reader goroutine a moment to enter blocked Read.
			time.Sleep(30 * time.Millisecond)

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- resp.Close()
			}()

			select {
			case <-closeDone:
			case <-time.After(2 * time.Second):
				t.Fatal("resp.Close() deadlocked behind active Read() on stalled stream")
			}

			select {
			case <-readDone:
			case <-time.After(2 * time.Second):
				t.Fatal("blocked Read() did not exit promptly after resp.Close()")
			}

			// Concurrent double-Close must be race-free.
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					_ = resp.Close()
				})
			}
			wg.Wait()
		})
	}
}

// --- P0-2: Lost Frontier leases must not double-decrement PendingWork or run unfenced DLQ/Control-Plane side effects ---

type dropFirstExtendFrontier struct {
	*anansi.MemoryFrontier
	targetID    string
	droppedOnce atomic.Bool
	droppedTok  atomic.Pointer[string]
}

func (f *dropFirstExtendFrontier) ExtendBatch(ctx context.Context, leases []anansi.Lease, ttl time.Duration) error {
	filtered := make([]anansi.Lease, 0, len(leases))
	for _, l := range leases {
		if l.ID == f.targetID {
			if tok := f.droppedTok.Load(); tok != nil && *tok == l.Token {
				continue
			}
			if f.droppedOnce.CompareAndSwap(false, true) {
				t := l.Token
				f.droppedTok.Store(&t)
				continue
			}
		}
		filtered = append(filtered, l)
	}
	return f.MemoryFrontier.ExtendBatch(ctx, filtered, ttl)
}

func TestP0_2_LostLeaseDoesNotPrematurelyStopEngineOrExecuteUnfencedDLQ(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req1 := anansi.NewRequest("https://example.com/1", anansi.WithMaxRetries(0))
		req2 := anansi.NewRequest("https://example.com/2", anansi.WithMaxRetries(1))

		baseFrontier := anansi.NewMemoryFrontier()
		defer baseFrontier.Close()
		frontier := &dropFirstExtendFrontier{
			MemoryFrontier: baseFrontier,
			targetID:       req1.ID,
		}
		dlq := &stubDLQ{}
		events := &stubEventListener{}

		var req1Attempt atomic.Int32
		var req2Attempt atomic.Int32
		var req1Committed atomic.Int32
		var req2Committed atomic.Int32
		var onFailedCalls atomic.Int32

		req1FirstInHandler := make(chan struct{})
		releaseStaleReq1 := make(chan struct{})

		dl := &stubDownloader{
			fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
				switch attempt.Request.URL {
				case req1.URL:
					req1Attempt.Add(1)
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				case req2.URL:
					if req2Attempt.Add(1) == 1 {
						// Fail once so /2 sits in Frontier retry backoff while /1's stale lease finishes!
						return nil, errors.New("transient error on req2")
					}
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				default:
					return &anansi.Response{Request: attempt.Request, StatusCode: http.StatusOK}, nil
				}
			},
		}

		spider := &failedRecordingSpider{
			funcSpider: funcSpider{
				name:  "p0-2-lost-lease",
				seeds: []*anansi.Request{req1, req2},
				register: func(r *anansi.Router) {
					r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
						if scope.Request().URL == req1.URL {
							if req1Attempt.Load() == 1 {
								close(req1FirstInHandler)
								<-releaseStaleReq1
								// Stale worker returns fatal error -> deadLetterLease MUST verify
								// fencing token first and NOT emit DLQ / OnFailed / TaskDeadLettered!
								return anansi.Fatal(errors.New("stale worker error"))
							}
							req1Committed.Add(1)
							return nil
						}
						req2Committed.Add(1)
						return nil
					})
				},
			},
			onFailed: func() {
				onFailedCalls.Add(1)
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(2),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithEventListener(events),
			anansi.WithLeaseTTL(100*time.Millisecond),
			anansi.WithRetryBackoff(500*time.Millisecond),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		runDone := make(chan error, 1)
		go func() { runDone <- eng.Run(context.Background(), spider) }()

		<-req1FirstInHandler
		// Wait past LeaseTTL (100ms) while req2 is still in its 500ms retry backoff
		// so Worker 2 reclaims and commits req1 BEFORE req2 becomes ready.
		for req1Committed.Load() == 0 {
			time.Sleep(20 * time.Millisecond)
			synctest.Wait()
		}

		// Now release stale Worker 1 while req2 is STILL delayed in Frontier (Ready == 1)!
		close(releaseStaleReq1)

		if err := <-runDone; err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		if req1Committed.Load() != 1 || req2Committed.Load() != 1 {
			t.Fatalf("expected both req1 and req2 committed once, got req1=%d req2=%d", req1Committed.Load(), req2Committed.Load())
		}
		if onFailedCalls.Load() != 0 {
			t.Fatalf("stale lost lease must not invoke OnFailed, got %d", onFailedCalls.Load())
		}
		dlq.mu.Lock()
		dlqLen := len(dlq.records)
		dlq.mu.Unlock()
		if dlqLen != 0 {
			t.Fatalf("stale lost lease must not write to DeadLetterSink, got %d records", dlqLen)
		}
		events.mu.Lock()
		for _, ev := range events.events {
			if ev.Kind == anansi.TaskDeadLettered {
				t.Fatalf("stale lost lease must not emit TaskDeadLettered event: %+v", ev)
			}
		}
		events.mu.Unlock()
	})
}

type failedRecordingSpider struct {
	funcSpider
	onFailed func()
}

func (s *failedRecordingSpider) OnFailed(_ context.Context, _ *anansi.Request, _ *anansi.Response, _ error) error {
	if s.onFailed != nil {
		s.onFailed()
	}
	return nil
}

// --- P0-3: HTTPDownloader TargetIP keep-alive pool isolation ---

func TestP0_3_HTTPDownloaderTargetIPIsolatesKeepAlivePoolsAndSafeDialer(t *testing.T) {
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "from-srv1")
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "from-srv2")
	}))
	defer srv2.Close()

	dl := anansi.NewHTTPDownloader()
	defer dl.Close()

	// Request 1 warms keep-alive connection for shared.example.com -> srv1.
	r1, err := dl.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("http://shared.example.com/a"),
		TargetIP: srv1.Listener.Addr().String(),
	})
	if err != nil {
		t.Fatalf("Download srv1 failed: %v", err)
	}
	if r1.Text() != "from-srv1" {
		t.Fatalf("r1 body = %q, want from-srv1", r1.Text())
	}

	// Request 2 uses the SAME hostname with TargetIP = srv2; MUST hit srv2, never srv1's warm socket!
	r2, err := dl.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("http://shared.example.com/b"),
		TargetIP: srv2.Listener.Addr().String(),
	})
	if err != nil {
		t.Fatalf("Download srv2 failed: %v", err)
	}
	if r2.Text() != "from-srv2" {
		t.Fatalf("r2 body = %q, want from-srv2 (keep-alive pool misrouted across TargetIPs)", r2.Text())
	}

	// Verify SafeDialer direct request with TargetIP="" cannot bypass CheckHost via a warm TargetIP socket.
	var rawDialer net.Dialer
	sd := anansi.NewSafeDialer(
		anansi.WithAllowedCIDRs(netip.MustParsePrefix("127.0.0.1/32")),
		anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
			if host == "corp.example" {
				return []netip.Addr{netip.MustParseAddr("10.0.0.5")}, nil // blocked RFC1918
			}
			return nil, errors.New("unexpected lookup: " + host)
		})),
		anansi.WithBaseDialer(rawDialer.DialContext),
	)
	dlSafe := anansi.NewHTTPDownloader(anansi.WithSafeDialer(sd))
	defer dlSafe.Close()

	rAllowed, err := dlSafe.Download(context.Background(), &anansi.Attempt{
		Request:  anansi.NewRequest("http://corp.example/ok"),
		TargetIP: srv1.Listener.Addr().String(),
	})
	if err != nil || rAllowed.Text() != "from-srv1" {
		t.Fatalf("allowed TargetIP request failed: resp=%v err=%v", rAllowed, err)
	}

	// Request 2 with TargetIP="" MUST resolve DNS and fail closed with ErrBlockedAddress!
	_, err = dlSafe.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("http://corp.example/secret"),
	})
	if !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("expected ErrBlockedAddress when TargetIP empty resolves to 10.0.0.5, got %v", err)
	}
}

// --- P0-4: SafeDialer IPv6-embedded IPv4 SSRF bypass ranges ---

func TestP0_4_SafeDialerBlocksIPv6EmbeddedIPv4Ranges(t *testing.T) {
	sd := anansi.NewSafeDialer()

	blocked := []string{
		"::169.254.169.254",        // ::/96 IPv4-compatible IPv6
		"::127.0.0.2",              // ::/96 IPv4-compatible loopback
		"::10.0.0.1",               // ::/96 IPv4-compatible RFC1918
		"::ffff:0:169.254.169.254", // ::ffff:0:0:0/96 SIIT
		"2002:a9fe:a9fe::1",        // 2002::/16 6to4 embedding 169.254.169.254
		"2002:7f00:0001::1",        // 2002::/16 6to4 embedding 127.0.0.1
		"2002:0a00:0001::1",        // 2002::/16 6to4 embedding 10.0.0.1
		"192.88.99.1",              // 192.88.99.0/24 6to4 relay anycast
		"2001:0000:4136:e378::1",   // 2001::/32 Teredo
		"64:ff9b:1::a9fe:a9fe",     // 64:ff9b:1::/48 local-use NAT64
		"2001:20::1",               // 2001:20::/28 ORCHIDv2
	}
	for _, raw := range blocked {
		ip := netip.MustParseAddr(raw)
		if err := sd.CheckIP(ip); !errors.Is(err, anansi.ErrBlockedAddress) {
			t.Errorf("CheckIP(%q) = %v, want ErrBlockedAddress", raw, err)
		}
	}

	// Ensure ::1 still respects WithAllowLoopback(true) even though ::/96 is blocked.
	sdLoop := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))
	if err := sdLoop.CheckIP(netip.MustParseAddr("::1")); err != nil {
		t.Fatalf("expected ::1 allowed with WithAllowLoopback(true), got %v", err)
	}
	if err := sdLoop.CheckIP(netip.MustParseAddr("::169.254.169.254")); !errors.Is(err, anansi.ErrBlockedAddress) {
		t.Fatalf("expected ::169.254.169.254 still blocked even with AllowLoopback, got %v", err)
	}
}

// --- Audit 3 Finding #1 (Root): FallbackDownloader non-HTTP / unsupported scheme guard ---

func TestAudit3_1_FallbackDownloaderNeverEscalatesNonHTTPSchemes(t *testing.T) {
	badURLs := []string{
		"file:///etc/passwd",
		"view-source:file:///etc/passwd",
		"chrome://settings",
		"data:text/html,<h1>hi</h1>",
		"ftp://example.com/secret",
		"javascript:alert(1)",
	}
	for _, rawURL := range badURLs {
		t.Run(rawURL, func(t *testing.T) {
			primary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return nil, fmt.Errorf(`Get %q: unsupported protocol scheme`, rawURL)
			}}
			secondary := &mockFallbackDownloader{fn: func(_ context.Context, _ *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{StatusCode: 200, Body: []byte("leaked")}, nil
			}}

			fd, err := anansi.NewFallbackDownloader([]anansi.Downloader{primary, secondary})
			if err != nil {
				t.Fatalf("NewFallbackDownloader: %v", err)
			}
			_, err = fd.Download(context.Background(), &anansi.Attempt{
				Request: anansi.NewRequest(rawURL),
			})
			if err == nil {
				t.Fatalf("expected error for %q", rawURL)
			}
			if secondary.calls.Load() != 0 {
				t.Fatalf("secondary downloader escalated non-HTTP scheme %q (%d calls)", rawURL, secondary.calls.Load())
			}
		})
	}

	// Even if req is nil, "unsupported protocol scheme" error must not fall back.
	if anansi.DefaultShouldFallback(nil, nil, errors.New(`unsupported protocol scheme "file"`)) {
		t.Fatal("DefaultShouldFallback returned true for unsupported protocol scheme error")
	}
}

// --- P1-1: Trailing-dot FQDN host normalization ---

func TestP1_1_TrailingDotFQDNNormalization(t *testing.T) {
	reg := anansi.NewPolicyRegistry().
		DomainRule("api.example.com", anansi.RateRule{Rate: 1, MaxConcurrency: 1}).
		URLPrefixRule("api.example.com/v1", anansi.RateRule{Rate: 2, MaxConcurrency: 1}).
		DomainRule("*.sub.example.com.", anansi.RateRule{Rate: 3, MaxConcurrency: 1})

	reqDot := anansi.NewRequest("https://api.example.com./v1/users")
	reqClean := anansi.NewRequest("https://api.example.com/v1/users")

	cDot := reg.ResolveConstraints(reqDot, nil, "")
	cClean := reg.ResolveConstraints(reqClean, nil, "")
	if len(cDot) == 0 || len(cDot) != len(cClean) || cDot[0].Key != cClean[0].Key {
		t.Fatalf("constraints mismatch for trailing dot: dot=%+v clean=%+v", cDot, cClean)
	}
	if reg.ResolveBucket(reqDot) != reg.ResolveBucket(reqClean) {
		t.Fatalf("bucket mismatch: dot=%q clean=%q", reg.ResolveBucket(reqDot), reg.ResolveBucket(reqClean))
	}

	wildDot := reg.ResolveConstraints(anansi.NewRequest("https://a.sub.example.com./x"), nil, "")
	if len(wildDot) != 1 || wildDot[0].Key != "a.sub.example.com" {
		t.Fatalf("wildcard trailing-dot constraints = %+v", wildDot)
	}

	fpDot, err1 := reqDot.Fingerprint()
	fpClean, err2 := reqClean.Fingerprint()
	if err1 != nil || err2 != nil || fpDot != fpClean {
		t.Fatalf("fingerprint mismatch: dot=(%q,%v) clean=(%q,%v)", fpDot, err1, fpClean, err2)
	}

	// HostBreaker & SafeDialer also normalize trailing dots consistently.
	hb := anansi.NewHostBreaker()
	hb.Trip("api.example.com.")
	if _, cooling := hb.Cooldown("api.example.com"); !cooling {
		t.Fatal("expected HostBreaker cooldown to match across trailing dot")
	}

	var lookedUp string
	sd := anansi.NewSafeDialer(anansi.WithSafeDNSResolver(anansi.SafeDNSResolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
		lookedUp = host
		return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
	})))
	if err := sd.CheckHost(context.Background(), "api.example.com."); err != nil {
		t.Fatalf("SafeDialer.CheckHost(trailing dot) failed: %v", err)
	}
	if lookedUp != "api.example.com" {
		t.Fatalf("SafeDialer DNS lookup host = %q, want %q", lookedUp, "api.example.com")
	}
}

// --- P1-2: Multi-node BatchCoordinator 1:N follower progress + Frontier sibling dedup wedge ---

func TestP1_2_MultiNodeOneToNFollowerAndFrontierSiblingDedup(t *testing.T) {
	t.Run("FollowerOneToNSettlesOnceWithoutPrematureBatchAdvance", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newMemTaskStore(
				anansi.SeedTask{ID: "t1", Spider: "dist", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("3")},
				anansi.SeedTask{ID: "t2", Spider: "dist", BatchVersion: 1, State: anansi.TaskPending, Payload: []byte("1")},
			)
			batchStore := &memBatchStore{
				tasksPerRun: 2,
				current: &anansi.BatchRecord{
					Spider:     "dist",
					Version:    1,
					StartedAt:  time.Now(),
					TotalTasks: 2,
				},
			}
			frontier := anansi.NewMemoryFrontier()
			defer frontier.Close()

			builder := func(task anansi.SeedTask) ([]*anansi.Request, error) {
				if task.ID == "t1" {
					return []*anansi.Request{
						anansi.NewRequest("https://example.com/t1/1"),
						anansi.NewRequest("https://example.com/t1/2"),
						anansi.NewRequest("https://example.com/t1/3"),
					}, nil
				}
				return []*anansi.Request{anansi.NewRequest("https://example.com/t2/1")}, nil
			}

			leader := anansi.NewBatchCoordinator(
				anansi.BatchCoordinatorConfig{
					TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
						Spider:       "dist",
						Owner:        "leader",
						TaskLeaseTTL: 1 * time.Second,
						LowWatermark: 100,
					},
					BatchInterval: 10 * time.Millisecond,
				},
				store, batchStore, frontier, nil, builder,
			)
			follower := anansi.NewBatchCoordinator(
				anansi.BatchCoordinatorConfig{
					TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
						Spider:       "dist",
						Owner:        "follower",
						TaskLeaseTTL: 1 * time.Second,
					},
				},
				store, batchStore, frontier, nil, builder,
			)

			pushed, err := leader.PumpOnce(context.Background())
			if err != nil || pushed != 4 {
				t.Fatalf("PumpOnce = (%d, %v), want (4, nil)", pushed, err)
			}

			// Pop only t1's 3 requests and execute them through an Engine wired to follower!
			leases, err := frontier.PopBatch(context.Background(), anansi.PopParams{Limit: 4, LeaseTTL: time.Minute})
			if err != nil || len(leases) != 4 {
				t.Fatalf("PopBatch = (%d, %v), want 4", len(leases), err)
			}
			t1Reqs := make([]*anansi.Request, 0, 3)
			for _, l := range leases {
				if l.Request.RootTaskID == "t1" {
					t1Reqs = append(t1Reqs, l.Request)
				}
			}

			followerFrontier := anansi.NewMemoryFrontier()
			defer followerFrontier.Close()
			dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
				return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
			}}
			eng := anansi.NewEngine(
				anansi.WithConcurrency(1),
				anansi.WithFrontier(followerFrontier),
				anansi.WithDownloader(dl),
				anansi.WithEventListener(follower),
				anansi.WithPollInterval(5*time.Millisecond),
			)
			sp := &funcSpider{
				name:  "dist",
				seeds: t1Reqs,
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			}
			if err := eng.Run(context.Background(), sp); err != nil {
				t.Fatalf("follower Engine.Run: %v", err)
			}

			// t1 MUST be marked Done exactly once, DoneTasks MUST be 1 (NOT 3!), and Batch 1 MUST NOT advance while t2 is running!
			if st, _ := store.taskState("t1"); st != anansi.TaskDone {
				t.Fatalf("t1 state = %v, want TaskDone", st)
			}
			if got := batchStore.updateCalls.Load(); got != 1 {
				t.Fatalf("BatchStore.UpdateProgress called %d times for 1:3 task on follower, want 1", got)
			}
			rec, _ := batchStore.CurrentBatch(context.Background(), "dist")
			if rec.DoneTasks != 1 || rec.Version != 1 {
				t.Fatalf("unexpected BatchRecord after t1 on follower: %+v", rec)
			}

			// Leader sweeps stale tasks cleanly after 2*TaskLeaseTTL (no unbounded leader.tasks leak).
			time.Sleep(3 * time.Second)
			if _, err := leader.ReclaimOnce(context.Background()); err != nil {
				t.Fatalf("ReclaimOnce: %v", err)
			}
		})
	})

	t.Run("SingleNodeSiblingAndInFlightFrontierDedupDoesNotWedge", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newMemTaskStore(
				anansi.SeedTask{ID: "t-dup", Spider: "dedup", BatchVersion: 1, State: anansi.TaskPending},
			)
			frontier := anansi.NewMemoryFrontier()
			defer frontier.Close()

			// Pre-populate an in-flight request in Frontier so Filter doesn't know about it yet.
			if err := frontier.PushBatch(context.Background(), []*anansi.Request{
				anansi.NewRequest("https://example.com/already-inflight"),
			}); err != nil {
				t.Fatalf("PushBatch pre-existing: %v", err)
			}

			tc := anansi.NewTaskCoordinator(
				anansi.TaskCoordinatorConfig{Spider: "dedup", LowWatermark: 100},
				store, frontier, nil,
				func(task anansi.SeedTask) ([]*anansi.Request, error) {
					return []*anansi.Request{
						anansi.NewRequest("https://example.com/item#1"),
						anansi.NewRequest("https://example.com/item#2"), // same canonical FP as #1
						anansi.NewRequest("https://example.com/already-inflight"),
					}, nil
				},
			)

			pushed, err := tc.PumpOnce(context.Background())
			if err != nil {
				t.Fatalf("PumpOnce failed: %v", err)
			}
			if pushed != 1 {
				t.Fatalf("pushed = %d, want 1", pushed)
			}

			// Committing the 1 unique pushed request must immediately settle t-dup!
			if err := tc.OnTaskEvent(context.Background(), anansi.TaskEvent{
				Kind:       anansi.TaskCommitted,
				RootTaskID: "t-dup",
			}); err != nil {
				t.Fatalf("OnTaskEvent failed: %v", err)
			}
			if st, _ := store.taskState("t-dup"); st != anansi.TaskDone {
				t.Fatalf("t-dup wedged with state %v, want TaskDone", st)
			}
		})
	})
}

// --- P1-3: Phase 2 shutdown timeout race in ackLease ---

func TestP1_3_AckLeaseSucceedsWhenDrainContextCancelsAfterPipelineCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := anansi.NewMemoryFrontier()
		defer frontier.Close()
		filter := anansi.NewMemorySetFilter()
		defer filter.Close()

		writeStarted := make(chan struct{})
		releaseWrite := make(chan struct{})

		type row struct {
			ID string `anansi:"id,unique"`
		}

		pipe := &stubPipeline{
			fn: func(_ context.Context, _ *anansi.ItemBatch) error {
				close(writeStarted)
				<-releaseWrite
				return nil
			},
		}

		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}

		seed := anansi.NewRequest("https://example.com/p1-3")
		spider := &funcSpider{
			name:  "p1-3",
			seeds: []*anansi.Request{seed},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					return scope.EmitItem(row{ID: "1"})
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(frontier),
			anansi.WithFilter(filter),
			anansi.WithDownloader(dl),
			anansi.WithPipeline(pipe),
			anansi.WithItemBatchSize(1),
			anansi.WithShutdownTimeout(100*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
		)

		runDone := make(chan error, 1)
		go func() { runDone <- eng.Run(context.Background(), spider) }()

		<-writeStarted
		// Trigger Phase 1 shutdown and let drainCtx expire right BEFORE WriteBatch returns nil.
		eng.Stop()
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()

		// Now Pipeline.WriteBatch returns nil after drainCtx expired -> ackLease MUST still Ack & AddBatch!
		close(releaseWrite)
		_ = <-runDone

		stats, err := frontier.Stats(context.Background())
		if err != nil {
			t.Fatalf("Stats: %v", err)
		}
		if stats.InFlight != 0 || stats.Ready != 0 {
			t.Fatalf("committed lease stranded after shutdown timeout: stats=%+v", stats)
		}
		fp, _ := seed.Fingerprint()
		seen, err := filter.ContainsBatch(context.Background(), []string{fp})
		if err != nil || !seen[0] {
			t.Fatalf("expected post-ack filter entry after durable commit, seen=%v err=%v", seen, err)
		}
	})
}

// --- P1-4: Cross-lease batch poisoning in flushRequests ---

type poisonRejectFrontier struct {
	*anansi.MemoryFrontier
	poisonURL    string
	batchRejects atomic.Int32
}

var _ anansi.CountingFrontier = (*poisonRejectFrontier)(nil)

func (f *poisonRejectFrontier) hasPoison(reqs []*anansi.Request) bool {
	for _, req := range reqs {
		if req != nil && req.URL == f.poisonURL {
			return true
		}
	}
	return false
}

func (f *poisonRejectFrontier) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	_, err := f.PushBatchWithCount(ctx, reqs)
	return err
}

func (f *poisonRejectFrontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
	if f.hasPoison(reqs) {
		if len(reqs) > 1 {
			f.batchRejects.Add(1)
		}
		return 0, errors.New("frontier rejected poisoned child URL")
	}
	return f.MemoryFrontier.PushBatchWithCount(ctx, reqs)
}

func TestP1_4_EmitRequestValidationAndFlushRequestsIsolateInvalidSibling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		baseFrontier := anansi.NewMemoryFrontier()
		defer baseFrontier.Close()
		frontier := &poisonRejectFrontier{
			MemoryFrontier: baseFrontier,
			poisonURL:      "https://example.com/poison-child",
		}
		dlq := &stubDLQ{}

		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}

		var validChildVisited atomic.Int32
		var badEmitErr atomic.Pointer[error]
		bothEmitted := make(chan struct{})
		var emitCount atomic.Int32

		spider := &funcSpider{
			name: "p1-4",
			seeds: []*anansi.Request{
				anansi.NewRequest("https://example.com/good", anansi.WithMaxRetries(0)),
				anansi.NewRequest("https://example.com/bad-sync", anansi.WithMaxRetries(0)),
				anansi.NewRequest("https://example.com/bad-poison", anansi.WithMaxRetries(0)),
			},
			register: func(r *anansi.Router) {
				r.Default(func(_ context.Context, scope *anansi.Scope, _ *anansi.Response) error {
					switch scope.Request().URL {
					case "https://example.com/good":
						child := anansi.NewRequest("https://example.com/valid-child")
						if err := scope.EmitRequest(child); err != nil {
							return err
						}
						// Post-emit caller mutation MUST NOT race with or corrupt the queued child.
						child.URL = ""
						if emitCount.Add(1) == 2 {
							close(bothEmitted)
						}
						<-bothEmitted
						return nil
					case "https://example.com/bad-sync":
						err := scope.EmitRequest(anansi.NewRequest(""))
						badEmitErr.Store(&err)
						return nil
					case "https://example.com/bad-poison":
						// Emit a request that causes Frontier batch push to fail, exercising
						// deterministic per-entry isolation in flushRequests with zero data race.
						if err := scope.EmitRequest(anansi.NewRequest("https://example.com/poison-child")); err != nil {
							return err
						}
						if emitCount.Add(1) == 2 {
							close(bothEmitted)
						}
						<-bothEmitted
						return nil
					case "https://example.com/valid-child":
						validChildVisited.Add(1)
						return nil
					}
					return nil
				})
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(3),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithDeadLetterSink(dlq),
			anansi.WithRequestBatchSize(10),
			anansi.WithRequestFlushInterval(50*time.Millisecond),
			anansi.WithPollInterval(5*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		if p := badEmitErr.Load(); p == nil || *p == nil {
			t.Fatal("expected synchronous error from Scope.EmitRequest(empty URL)")
		}
		if frontier.batchRejects.Load() == 0 {
			t.Fatal("expected valid-child and poison-child to share a batch push and trigger per-entry isolation")
		}
		if validChildVisited.Load() != 1 {
			t.Fatalf("innocent sibling's valid child was poisoned: visited=%d, want 1", validChildVisited.Load())
		}
		dlq.mu.Lock()
		defer dlq.mu.Unlock()
		if len(dlq.records) != 1 || dlq.records[0].Request.URL != "https://example.com/bad-poison" {
			t.Fatalf("expected only bad-poison in DLQ, got %+v", dlq.records)
		}
	})
}

// --- P1-5: MemoryAccountPool relogin ID preservation, failed relogin cooldown, concurrent remove/close ---

func TestP1_5_MemoryAccountPoolReloginIDPreservationAndFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var failRelogin atomic.Bool
		failRelogin.Store(true)

		pool := anansi.NewMemoryAccountPool(
			[]anansi.Account{{ID: "acct-1", ExclusiveTTL: 30 * time.Second}},
			anansi.WithAccountRelogin(func(_ context.Context, acct anansi.Account) (anansi.Account, error) {
				if failRelogin.Load() {
					return anansi.Account{}, errors.New("relogin endpoint 500")
				}
				// Attempt to change ID in ReloginFunc return value.
				acct.ID = "acct-changed-by-callback"
				acct.Cookies = []*http.Cookie{{Name: "tok", Value: "new"}}
				return acct, nil
			}),
		)
		defer pool.Close()

		l1, err := pool.Acquire(context.Background(), "example.com.")
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		_ = pool.Release(context.Background(), l1)

		// Failed ReloginFunc MUST apply backoff cooldown so next Acquire returns EgressSaturatedError (not immediate re-lease).
		if err := pool.Report(context.Background(), anansi.AccountOutcome{
			AccountID:   "acct-1",
			Host:        "example.com",
			StatusCode:  http.StatusUnauthorized,
			NeedRelogin: true,
		}); err == nil {
			t.Fatal("expected relogin error")
		}

		_, err = pool.Acquire(context.Background(), "example.com")
		var satErr *anansi.EgressSaturatedError
		if !errors.As(err, &satErr) || satErr.RetryAfter <= 0 {
			t.Fatalf("expected *EgressSaturatedError cooldown after failed relogin, got %v", err)
		}

		// Advance past cooldown and let ReloginFunc succeed with a mutated ID.
		time.Sleep(satErr.RetryAfter + time.Second)
		failRelogin.Store(false)
		if err := pool.Report(context.Background(), anansi.AccountOutcome{
			AccountID:   "acct-1",
			Host:        "example.com",
			StatusCode:  http.StatusUnauthorized,
			NeedRelogin: true,
		}); err != nil {
			t.Fatalf("successful relogin failed: %v", err)
		}

		l2, err := pool.Acquire(context.Background(), "example.com")
		if err != nil {
			t.Fatalf("Acquire after relogin failed: %v", err)
		}
		if l2.Account.ID != "acct-1" {
			t.Fatalf("Account.ID desynced after relogin: got %q, want %q", l2.Account.ID, "acct-1")
		}
		if err := pool.Release(context.Background(), l2); err != nil {
			t.Fatalf("Release failed: %v", err)
		}

		// Immediately re-acquiring proves Release succeeded (did not stay locked for 30s ExclusiveTTL).
		l3, err := pool.Acquire(context.Background(), "example.com")
		if err != nil {
			t.Fatalf("re-Acquire immediately after Release failed (ID desync?): %v", err)
		}
		_ = pool.Release(context.Background(), l3)

		// Remove("acct-1") must remove the account cleanly (no zombie).
		pool.Remove("acct-1")
		if _, err := pool.Acquire(context.Background(), "example.com"); !errors.Is(err, anansi.ErrNoAvailableAccount) {
			t.Fatalf("expected ErrNoAvailableAccount after Remove, got %v", err)
		}
	})
}

// --- P1-6: RequestModifier runs before EgressPlanner.Plan & preserves account metadata ---

type p1_6ModifyingSpider struct {
	funcSpider
	modify func(ctx context.Context, req *anansi.Request) error
}

func (s *p1_6ModifyingSpider) ModifyRequest(ctx context.Context, req *anansi.Request) error {
	return s.modify(ctx, req)
}

func TestP1_6_RequestModifierRunsBeforeEgressPlanAndProtectsAccountMeta(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var resolvedHosts []string
		var dnsMu sync.Mutex
		dnsRes := targetIPResolverFunc(func(_ context.Context, host string) (string, error) {
			dnsMu.Lock()
			resolvedHosts = append(resolvedHosts, host)
			dnsMu.Unlock()
			if host == "cdn.example.net" {
				return "203.0.113.20", nil
			}
			return "203.0.113.10", nil
		})

		policy := anansi.NewPolicyRegistry().
			TargetIPRule(anansi.RateRule{Rate: 100, MaxConcurrency: 10})
		limiter := anansi.NewMemoryRateLimiter()
		defer limiter.Close()
		acctPool := anansi.NewMemoryAccountPool([]anansi.Account{
			{ID: "acct-1", ProxyID: "p1", Headers: http.Header{"X-Acct": []string{"ok"}}},
		})
		defer acctPool.Close()

		var seenTargetIP, seenURL, seenAcctID string
		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			seenTargetIP = a.TargetIP
			seenURL = a.Request.URL
			seenAcctID = anansi.RequestAccountID(a.Request)
			return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
		}}

		seed := anansi.NewRequest("https://logical.example.com/item")
		_ = seed.SetMeta(anansi.AccountIDMetaKey, "pre-existing-acct")

		spider := &p1_6ModifyingSpider{
			funcSpider: funcSpider{
				name:  "p1-6",
				seeds: []*anansi.Request{seed},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error { return nil })
				},
			},
			modify: func(_ context.Context, req *anansi.Request) error {
				req.URL = "https://cdn.example.net/item"
				req.RawMeta = nil // attempt to wipe metadata
				return nil
			},
		}

		planner := anansi.NewEgressPlanner(policy, limiter, anansi.WithDNSResolver(dnsRes))
		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithDownloader(dl),
			anansi.WithEgressPlanner(planner),
			anansi.WithAccountPool(acctPool),
			anansi.WithPollInterval(5*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		if seenURL != "https://cdn.example.net/item" {
			t.Fatalf("seenURL = %q, want cdn URL", seenURL)
		}
		if seenTargetIP != "203.0.113.20" {
			t.Fatalf("TargetIP = %q, want 203.0.113.20 (resolved for modified host cdn.example.net)", seenTargetIP)
		}
		if seenAcctID != "acct-1" {
			t.Fatalf("seenAcctID = %q, want acct-1", seenAcctID)
		}
		dnsMu.Lock()
		defer dnsMu.Unlock()
		if len(resolvedHosts) != 1 || resolvedHosts[0] != "cdn.example.net" {
			t.Fatalf("DNS resolved hosts = %v, want [cdn.example.net]", resolvedHosts)
		}
	})
}

type targetIPResolverFunc func(ctx context.Context, host string) (string, error)

func (f targetIPResolverFunc) Resolve(ctx context.Context, host string) (string, error) {
	return f(ctx, host)
}

// --- P1-7: Automatic HTTP 429 / 503+Retry-After runs BEFORE Validator.Validate ---

type p1_7ValidatingSpider struct {
	funcSpider
	validateCalls atomic.Int32
}

func (s *p1_7ValidatingSpider) Validate(_ context.Context, resp *anansi.Response) error {
	s.validateCalls.Add(1)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bad status: %d", resp.StatusCode)
	}
	return nil
}

func TestP1_7_HTTP429And503RetryAfterDeferBeforeValidator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frontier := newStubFrontier()
		var attempts atomic.Int32

		dl := &stubDownloader{fn: func(_ context.Context, a *anansi.Attempt) (*anansi.Response, error) {
			switch attempts.Add(1) {
			case 1, 2, 3, 4:
				// 4 consecutive 429s (> DefaultMaxRetries=3) MUST defer without burning Failures!
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusTooManyRequests,
					Headers:    http.Header{"Retry-After": []string{"1"}},
				}, nil
			case 5:
				// 503 with Retry-After MUST also defer without burning Failures!
				return &anansi.Response{
					Request:    a.Request,
					StatusCode: http.StatusServiceUnavailable,
					Headers:    http.Header{"Retry-After": []string{"1"}},
				}, nil
			default:
				return &anansi.Response{Request: a.Request, StatusCode: http.StatusOK}, nil
			}
		}}

		var handlerCalls atomic.Int32
		spider := &p1_7ValidatingSpider{
			funcSpider: funcSpider{
				name:  "p1-7",
				seeds: []*anansi.Request{anansi.NewRequest("https://example.com/rate", anansi.WithMaxRetries(2))},
				register: func(r *anansi.Router) {
					r.Default(func(context.Context, *anansi.Scope, *anansi.Response) error {
						handlerCalls.Add(1)
						return nil
					})
				},
			},
		}

		eng := anansi.NewEngine(
			anansi.WithConcurrency(1),
			anansi.WithFrontier(frontier),
			anansi.WithDownloader(dl),
			anansi.WithPollInterval(10*time.Millisecond),
		)

		if err := eng.Run(context.Background(), spider); err != nil {
			t.Fatalf("Engine.Run failed: %v", err)
		}

		if handlerCalls.Load() != 1 {
			t.Fatalf("handlerCalls = %d, want 1 (429/503+Retry-After must not dead-letter via Validator)", handlerCalls.Load())
		}
		if spider.validateCalls.Load() != 1 {
			t.Fatalf("Validator called %d times, want 1 (only on final 200 OK)", spider.validateCalls.Load())
		}
		frontier.mu.Lock()
		defer frontier.mu.Unlock()
		if len(frontier.nacked) != 5 {
			t.Fatalf("nacked count = %d, want 5 NackDefers", len(frontier.nacked))
		}
		for i, n := range frontier.nacked {
			if n.Action != anansi.NackDefer {
				t.Fatalf("nack[%d].Action = %v, want NackDefer", i, n.Action)
			}
		}
	})
}
