package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	extrod "github.com/ShellMonster/anansi-spider/ext/rod"
)

func newSPADemoServer() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<!doctype html>
<html>
<head><title>Anansi SPA Demo</title></head>
<body>
  <div id="app">Loading...</div>
  <button id="load-more" type="button">Load Products</button>
  <ul id="items"></ul>
  <script>
    const token = localStorage.getItem("demo_token") || "anonymous";
    document.getElementById("app").textContent = "Session token: " + token;
    document.getElementById("load-more").addEventListener("click", async () => {
      const res = await fetch("/api/spa/items");
      const data = await res.json();
      localStorage.setItem("last_loaded", String(data.items.length));
      const ul = document.getElementById("items");
      ul.innerHTML = data.items.map(it => "<li class='item'>" + it.name + "</li>").join("");
    });
  </script>
</body>
</html>`)
	})

	mux.HandleFunc("/api/spa/items", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = io.WriteString(w, `{"items":[{"id":1,"name":"Rendered Widget A"},{"id":2,"name":"Rendered Widget B"}]}`)
	})

	return httptest.NewServer(mux)
}

func findBrowserBinary(override string) string {
	if override != "" {
		return override
	}
	candidates := []string{
		"chromium",
		"chromium-browser",
		"google-chrome",
		"google-chrome-stable",
		"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
		"/Applications/Chromium.app/Contents/MacOS/Chromium",
	}
	for _, c := range candidates {
		if strings.HasPrefix(c, "/") {
			if _, err := os.Stat(c); err == nil {
				return c
			}
			continue
		}
		if p, err := exec.LookPath(c); err == nil {
			return p
		}
	}
	return ""
}

func main() {
	headless := flag.Bool("headless", true, "run Chromium in headless mode")
	binPath := flag.String("chrome", "", "optional path to Chromium/Chrome executable")
	flag.Parse()

	browserBin := findBrowserBinary(*binPath)
	if browserBin == "" {
		fmt.Println("No Chromium/Chrome executable found on PATH or standard macOS/Linux locations.")
		fmt.Println("Install Chromium or pass -chrome=/path/to/chromium to run the live SPA render demo.")
		return
	}

	srv := newSPADemoServer()
	defer srv.Close()

	// SafeDialer routes Chromium through the in-process SSRF guard proxy; allow loopback for this demo.
	safeDialer := anansi.NewSafeDialer(anansi.WithAllowLoopback(true))

	dl := extrod.NewRenderDownloader(
		extrod.WithExecutablePath(browserBin),
		extrod.WithHeadless(*headless),
		extrod.WithSafeDialer(safeDialer),
		extrod.WithPoolSize(2),
		extrod.WithMaxBrowsers(1),
		extrod.WithWaitUntil(extrod.WaitLoad),
		extrod.WithRequestTimeout(20*time.Second),
	)
	defer dl.Close()

	spec := extrod.RenderSpec{
		WaitSelector:        "#load-more",
		WaitSelectorTimeout: 5 * time.Second,
		Actions: []extrod.RenderAction{
			{Type: extrod.ActionClick, Selector: "#load-more", Timeout: 5 * time.Second},
			{Type: extrod.ActionWait, Delay: 150 * time.Millisecond},
			{Type: extrod.ActionScroll, ScrollY: 400},
		},
		CaptureXHRPatterns:  []string{"/api/spa/"},
		MaxXHRCaptures:      8,
		MaxXHRBodyBytes:     64 << 10,
		CaptureScreenshot:   true,
		ScreenshotFormat:    "png",
		CaptureStorageState: true,
	}

	initialState := extrod.StorageState{
		Origin: srv.URL,
		LocalStorage: map[string]string{
			"demo_token": "ephemeral-token-42",
		},
	}

	req := anansi.NewRequest(
		srv.URL+"/",
		extrod.WithRenderSpec(spec),
		extrod.WithStorageState(initialState),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := dl.Download(ctx, &anansi.Attempt{Request: req})
	if err != nil {
		fmt.Fprintf(os.Stderr, "render failed (binary=%s): %v\n", browserBin, err)
		os.Exit(1)
	}
	defer resp.Close()

	xhrs := extrod.CapturedXHRs(resp)
	shot := extrod.Screenshot(resp)
	exported, hasState := extrod.ExportedStorageState(resp)

	fmt.Printf("Rendered SPA %s: status=%d html=%d bytes screenshot=%d bytes\n",
		resp.URL, resp.StatusCode, len(resp.Body), len(shot))
	fmt.Printf("Captured XHRs (%d):\n", len(xhrs))
	for _, x := range xhrs {
		fmt.Printf("  - %s %s -> %d (%s)\n", x.Method, x.URL, x.StatusCode, strings.TrimSpace(string(x.Body)))
	}
	if hasState {
		fmt.Printf("Exported StorageState: origin=%s localStorage=%v\n", exported.Origin, exported.LocalStorage)
	}
}
