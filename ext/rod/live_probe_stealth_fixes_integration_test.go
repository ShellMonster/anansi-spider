//go:build integration

package rod

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestIntegration_PR16_WorkerStealthSyncAndProcessArgs(t *testing.T) {
	var (
		mu      sync.Mutex
		reqHdrs = make(map[string]http.Header)
	)
	recordHeaders := func(r *http.Request) {
		mu.Lock()
		reqHdrs[r.URL.Path] = r.Header.Clone()
		mu.Unlock()
	}

	const pageHTML = `<!doctype html><html><body><div id="out">pending</div><script>
(async () => {
	const result = {
		windowUA: navigator.userAgent,
		windowLangs: Array.from(navigator.languages || []),
		windowIntl: Intl.DateTimeFormat().resolvedOptions().locale,
		dedicated: null,
		shared: null,
		service: null,
		errors: []
	};

	try {
		result.dedicated = await new Promise((resolve, reject) => {
			const w = new Worker('/worker.js');
			const t = setTimeout(() => reject(new Error('dedicated timeout')), 5000);
			w.onmessage = (e) => { clearTimeout(t); w.terminate(); resolve(e.data); };
			w.onerror = (e) => { clearTimeout(t); reject(new Error(e.message || 'dedicated error')); };
		});
	} catch (err) {
		result.errors.push('dedicated: ' + String(err));
	}

	try {
		result.shared = await new Promise((resolve, reject) => {
			const sw = new SharedWorker('/shared.js');
			const t = setTimeout(() => reject(new Error('shared timeout')), 5000);
			sw.port.onmessage = (e) => { clearTimeout(t); resolve(e.data); };
			sw.onerror = (e) => { clearTimeout(t); reject(new Error(e.message || 'shared error')); };
			sw.port.start();
			sw.port.postMessage('ping');
		});
	} catch (err) {
		result.errors.push('shared: ' + String(err));
	}

	try {
		const reg = await navigator.serviceWorker.register('/sw.js');
		await navigator.serviceWorker.ready;
		const worker = reg.active || reg.installing || reg.waiting;
		result.service = await new Promise((resolve, reject) => {
			const ch = new MessageChannel();
			const t = setTimeout(() => reject(new Error('sw timeout')), 5000);
			ch.port1.onmessage = (e) => { clearTimeout(t); resolve(e.data); };
			worker.postMessage('ping', [ch.port2]);
		});
		await reg.unregister();
	} catch (err) {
		result.errors.push('service: ' + String(err));
	}

	const el = document.getElementById('out');
	el.textContent = JSON.stringify(result);
	el.setAttribute('data-done', '1');
})();
</script></body></html>`

	const dedicatedJS = `
const snapshot = {
	ua: self.navigator.userAgent,
	langs: Array.from(self.navigator.languages || []),
	intl: Intl.DateTimeFormat().resolvedOptions().locale,
	brands: self.navigator.userAgentData ? self.navigator.userAgentData.brands : []
};
self.postMessage(snapshot);
`

	const sharedJS = `
const snapshot = {
	ua: self.navigator.userAgent,
	langs: Array.from(self.navigator.languages || []),
	intl: Intl.DateTimeFormat().resolvedOptions().locale,
	brands: self.navigator.userAgentData ? self.navigator.userAgentData.brands : []
};
self.onconnect = (e) => {
	const port = e.ports[0];
	port.onmessage = () => port.postMessage(snapshot);
};
`

	const swJS = `
const snapshot = {
	ua: self.navigator.userAgent,
	langs: Array.from(self.navigator.languages || []),
	intl: Intl.DateTimeFormat().resolvedOptions().locale,
	brands: self.navigator.userAgentData ? self.navigator.userAgentData.brands : []
};
self.addEventListener('install', (e) => e.waitUntil(self.skipWaiting()));
self.addEventListener('activate', (e) => e.waitUntil(self.clients.claim()));
self.addEventListener('message', (e) => {
	if (e.ports && e.ports[0]) {
		e.ports[0].postMessage(snapshot);
	}
});
`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recordHeaders(r)
		switch r.URL.Path {
		case "/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(pageHTML))
		case "/worker.js":
			w.Header().Set("Content-Type", "application/javascript")
			_, _ = w.Write([]byte(dedicatedJS))
		case "/shared.js":
			w.Header().Set("Content-Type", "application/javascript")
			_, _ = w.Write([]byte(sharedJS))
		case "/sw.js":
			w.Header().Set("Content-Type", "application/javascript")
			_, _ = w.Write([]byte(swJS))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Note: 127.0.0.1 is a potentially trustworthy origin in Chromium so
	// ServiceWorker and SharedWorker both register cleanly over HTTP.
	dl := NewRenderDownloader(testChromiumOpts(
		WithStealth(true),
		WithLocale("de-DE"),
		WithRequestTimeout(20*time.Second),
	)...)
	defer dl.Close()

	req := anansi.NewRequest(srv.URL + "/")
	if err := req.SetMeta(RenderSpecMetaKey, RenderSpec{
		WaitSelector:        `#out[data-done="1"]`,
		WaitSelectorTimeout: 10 * time.Second,
	}); err != nil {
		t.Fatalf("SetMeta(RenderSpecMetaKey): %v", err)
	}

	resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	html := string(resp.Body)
	start := strings.Index(html, `data-done="1">`)
	if start < 0 {
		t.Fatalf("missing output marker in HTML: %s", html)
	}
	raw := html[start+len(`data-done="1">`):]
	end := strings.Index(raw, `</div>`)
	if end < 0 {
		t.Fatalf("missing closing div in HTML: %s", html)
	}
	raw = raw[:end]

	type workerSnap struct {
		UA     string `json:"ua"`
		Langs  []string `json:"langs"`
		Intl   string `json:"intl"`
		Brands []struct {
			Brand   string `json:"brand"`
			Version string `json:"version"`
		} `json:"brands"`
	}
	var got struct {
		WindowUA    string      `json:"windowUA"`
		WindowLangs []string    `json:"windowLangs"`
		WindowIntl  string      `json:"windowIntl"`
		Dedicated   *workerSnap `json:"dedicated"`
		Shared      *workerSnap `json:"shared"`
		Service     *workerSnap `json:"service"`
		Errors      []string    `json:"errors"`
	}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("unmarshal worker result %q: %v", raw, err)
	}
	t.Logf("live chromium stealth snapshot: %s", raw)
	if len(got.Errors) > 0 {
		t.Fatalf("worker errors: %v", got.Errors)
	}

	for name, snap := range map[string]*workerSnap{
		"dedicated": got.Dedicated,
		"shared":    got.Shared,
		"service":   got.Service,
	} {
		if snap == nil {
			t.Fatalf("%s snapshot is nil", name)
		}
		if strings.Contains(snap.UA, "HeadlessChrome/") {
			t.Fatalf("%s leaked HeadlessChrome in navigator.userAgent: %q", name, snap.UA)
		}
		if !strings.Contains(snap.UA, "Chrome/") {
			t.Fatalf("%s expected Chrome/ in navigator.userAgent: %q", name, snap.UA)
		}
		if len(snap.Langs) == 0 || !strings.HasPrefix(strings.ToLower(snap.Langs[0]), "de") {
			t.Fatalf("%s top-level navigator.languages = %v, want de-*", name, snap.Langs)
		}
		if !strings.HasPrefix(strings.ToLower(snap.Intl), "de") {
			t.Fatalf("%s top-level Intl locale = %q, want de-*", name, snap.Intl)
		}
	}

	mu.Lock()
	for _, path := range []string{"/", "/worker.js", "/shared.js", "/sw.js"} {
		h := reqHdrs[path]
		if h == nil {
			mu.Unlock()
			t.Fatalf("missing recorded request for %s", path)
		}
		ua := h.Get("User-Agent")
		al := h.Get("Accept-Language")
		t.Logf("wire headers for %s: User-Agent=%q Accept-Language=%q", path, ua, al)
		if strings.Contains(ua, "HeadlessChrome/") {
			mu.Unlock()
			t.Fatalf("wire %s User-Agent leaked HeadlessChrome/: %q", path, ua)
		}
		if !strings.HasPrefix(strings.ToLower(al), "de") {
			mu.Unlock()
			t.Fatalf("wire %s Accept-Language = %q, want de-*", path, al)
		}
	}
	reqHdrs = make(map[string]http.Header)
	mu.Unlock()

	// Subtest 2: Process-level default (--lang=en-US --accept-lang=en-US,en) with
	// per-request Accept-Language: fr-FR,fr;q=0.9 proves synchronous
	// WaitForDebuggerOnStart overrides apply BEFORE top-level worker JS runs
	// (distinct from the process-level locale!).
	dlDefault := NewRenderDownloader(testChromiumOpts(
		WithStealth(true),
		WithRequestTimeout(20*time.Second),
	)...)
	defer dlDefault.Close()

	reqFR := anansi.NewRequest(
		srv.URL+"/",
		anansi.WithHeader("Accept-Language", "fr-FR,fr;q=0.9"),
	)
	if err := reqFR.SetMeta(RenderSpecMetaKey, RenderSpec{
		WaitSelector:        `#out[data-done="1"]`,
		WaitSelectorTimeout: 10 * time.Second,
	}); err != nil {
		t.Fatalf("SetMeta(RenderSpecMetaKey) FR: %v", err)
	}
	respFR, err := dlDefault.Download(context.Background(), &anansi.Attempt{Request: reqFR})
	if err != nil {
		t.Fatalf("Download FR failed: %v", err)
	}
	htmlFR := string(respFR.Body)
	startFR := strings.Index(htmlFR, `data-done="1">`)
	if startFR < 0 {
		t.Fatalf("missing FR output marker in HTML: %s", htmlFR)
	}
	rawFR := htmlFR[startFR+len(`data-done="1">`):]
	endFR := strings.Index(rawFR, `</div>`)
	if endFR < 0 {
		t.Fatalf("missing FR closing div in HTML: %s", htmlFR)
	}
	rawFR = rawFR[:endFR]
	var gotFR struct {
		WindowUA    string      `json:"windowUA"`
		WindowLangs []string    `json:"windowLangs"`
		WindowIntl  string      `json:"windowIntl"`
		Dedicated   *workerSnap `json:"dedicated"`
		Shared      *workerSnap `json:"shared"`
		Service     *workerSnap `json:"service"`
		Errors      []string    `json:"errors"`
	}
	if err := json.Unmarshal([]byte(rawFR), &gotFR); err != nil {
		t.Fatalf("unmarshal FR worker result %q: %v", rawFR, err)
	}
	t.Logf("live chromium per-request fr-FR stealth snapshot: %s", rawFR)
	if len(gotFR.Errors) > 0 {
		t.Fatalf("FR worker errors: %v", gotFR.Errors)
	}
	for name, snap := range map[string]*workerSnap{
		"dedicated": gotFR.Dedicated,
		"shared":    gotFR.Shared,
		"service":   gotFR.Service,
	} {
		if snap == nil {
			t.Fatalf("FR %s snapshot is nil", name)
		}
		if strings.Contains(snap.UA, "HeadlessChrome/") {
			t.Fatalf("FR %s leaked HeadlessChrome: %q", name, snap.UA)
		}
		if len(snap.Langs) == 0 || !strings.HasPrefix(strings.ToLower(snap.Langs[0]), "fr") {
			t.Fatalf("FR %s top-level navigator.languages = %v, want fr-* (proves WaitForDebuggerOnStart applied before line 1)", name, snap.Langs)
		}
		if !strings.HasPrefix(strings.ToLower(snap.Intl), "fr") {
			t.Fatalf("FR %s top-level Intl locale = %q, want fr-* (proves Emulation.setLocaleOverride applied before line 1)", name, snap.Intl)
		}
		if !hasLiveBrand(snap.Brands, "Google Chrome") {
			t.Fatalf("FR %s top-level userAgentData.brands missing Google Chrome: %+v", name, snap.Brands)
		}
	}

	// Subtest 3: Standalone stealth (no WithLocale, no Accept-Language header)
	// must report ["en-US", "en"] (with bare primary subtag) and Intl "en-US"
	// across Window and all Worker targets regardless of host OS locale.
	mu.Lock()
	reqHdrs = make(map[string]http.Header)
	mu.Unlock()

	reqStandalone := anansi.NewRequest(srv.URL + "/")
	if err := reqStandalone.SetMeta(RenderSpecMetaKey, RenderSpec{
		WaitSelector:        `#out[data-done="1"]`,
		WaitSelectorTimeout: 10 * time.Second,
	}); err != nil {
		t.Fatalf("SetMeta(RenderSpecMetaKey) standalone: %v", err)
	}
	respStandalone, err := dlDefault.Download(context.Background(), &anansi.Attempt{Request: reqStandalone})
	if err != nil {
		t.Fatalf("Download standalone stealth failed: %v", err)
	}
	htmlStandalone := string(respStandalone.Body)
	startStandalone := strings.Index(htmlStandalone, `data-done="1">`)
	if startStandalone < 0 {
		t.Fatalf("missing standalone output marker in HTML: %s", htmlStandalone)
	}
	rawStandalone := htmlStandalone[startStandalone+len(`data-done="1">`):]
	endStandalone := strings.Index(rawStandalone, `</div>`)
	if endStandalone < 0 {
		t.Fatalf("missing standalone closing div in HTML: %s", htmlStandalone)
	}
	rawStandalone = rawStandalone[:endStandalone]
	var gotStandalone struct {
		WindowUA    string      `json:"windowUA"`
		WindowLangs []string    `json:"windowLangs"`
		WindowIntl  string      `json:"windowIntl"`
		Dedicated   *workerSnap `json:"dedicated"`
		Shared      *workerSnap `json:"shared"`
		Service     *workerSnap `json:"service"`
		Errors      []string    `json:"errors"`
	}
	if err := json.Unmarshal([]byte(rawStandalone), &gotStandalone); err != nil {
		t.Fatalf("unmarshal standalone worker result %q: %v", rawStandalone, err)
	}
	t.Logf("live chromium standalone stealth snapshot: %s", rawStandalone)
	if len(gotStandalone.Errors) > 0 {
		t.Fatalf("standalone worker errors: %v", gotStandalone.Errors)
	}
	if len(gotStandalone.WindowLangs) < 2 || gotStandalone.WindowLangs[0] != "en-US" || gotStandalone.WindowLangs[1] != "en" {
		t.Fatalf("standalone window navigator.languages = %v, want [en-US en]", gotStandalone.WindowLangs)
	}
	if gotStandalone.WindowIntl != "en-US" {
		t.Fatalf("standalone window Intl locale = %q, want en-US", gotStandalone.WindowIntl)
	}
	for name, snap := range map[string]*workerSnap{
		"dedicated": gotStandalone.Dedicated,
		"shared":    gotStandalone.Shared,
		"service":   gotStandalone.Service,
	} {
		if snap == nil {
			t.Fatalf("standalone %s snapshot is nil", name)
		}
		if len(snap.Langs) < 2 || snap.Langs[0] != "en-US" || snap.Langs[1] != "en" {
			t.Fatalf("standalone %s navigator.languages = %v, want [en-US en]", name, snap.Langs)
		}
		if snap.Intl != "en-US" {
			t.Fatalf("standalone %s Intl locale = %q, want en-US", name, snap.Intl)
		}
	}
	mu.Lock()
	if al := reqHdrs["/"].Get("Accept-Language"); !strings.HasPrefix(al, "en-US,en") {
		mu.Unlock()
		t.Fatalf("standalone wire Accept-Language = %q, want prefix en-US,en", al)
	}
	mu.Unlock()
}

func hasLiveBrand(brands []struct {
	Brand   string `json:"brand"`
	Version string `json:"version"`
}, want string) bool {
	for _, b := range brands {
		if b.Brand == want {
			return true
		}
	}
	return false
}
