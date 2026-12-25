package rod

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/go-rod/rod/lib/launcher"
)

const chromeWindowChromeHeight = 88

// chromiumExecutableCandidates prefers official Chrome builds before stripped
// open-source Chromium binaries so native codec/PDF/brand fingerprints match
// real-world desktop Chrome.
var chromiumExecutableCandidates = []string{
	"google-chrome",
	"google-chrome-stable",
	"chrome",
	"chromium",
	"chromium-browser",
}

func darwinChromeBundlePaths(homeDir string) []string {
	paths := []string{"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"}
	if homeDir = strings.TrimSpace(homeDir); homeDir != "" {
		paths = append(paths, filepath.Join(homeDir, "Applications", "Google Chrome.app", "Contents", "MacOS", "Google Chrome"))
	}
	return paths
}

func resolveExecutablePath(explicit string) (string, error) {
	homeDir, _ := os.UserHomeDir()
	return resolveExecutablePathWith(
		explicit,
		runtime.GOOS,
		homeDir,
		func(p string) bool {
			info, err := os.Stat(p)
			return err == nil && !info.IsDir()
		},
		exec.LookPath,
		launcher.LookPath,
	)
}

func resolveExecutablePathWith(
	explicit string,
	goos string,
	homeDir string,
	fileExists func(string) bool,
	lookPath func(string) (string, error),
	launcherLookPath func() (string, bool),
) (string, error) {
	explicit = strings.TrimSpace(explicit)
	if explicit != "" {
		if fileExists(explicit) {
			return explicit, nil
		}
		if found, err := lookPath(explicit); err == nil {
			return found, nil
		}
		return "", fmt.Errorf("rod: configured chromium executable %q not found", explicit)
	}

	checkedDarwinBundles := false
	for _, name := range chromiumExecutableCandidates {
		if goos == "darwin" && !checkedDarwinBundles && (name == "chromium" || name == "chromium-browser") {
			checkedDarwinBundles = true
			for _, appPath := range darwinChromeBundlePaths(homeDir) {
				if fileExists(appPath) {
					return appPath, nil
				}
			}
		}
		if found, err := lookPath(name); err == nil {
			return found, nil
		}
	}
	if goos == "darwin" && !checkedDarwinBundles {
		for _, appPath := range darwinChromeBundlePaths(homeDir) {
			if fileExists(appPath) {
				return appPath, nil
			}
		}
	}
	if launcherLookPath != nil {
		if found, ok := launcherLookPath(); ok && found != "" {
			return found, nil
		}
	}
	return "", errors.New("rod: no local Chromium/Chrome executable found; set WithExecutablePath or WithControlURL")
}

func alignedWindowSize(vp Viewport) (width, height int) {
	width = vp.Width
	if width <= 0 {
		width = defaultViewportWidth
	}
	height = vp.Height
	if height <= 0 {
		height = defaultViewportHeight
	}
	if !vp.Mobile {
		height += chromeWindowChromeHeight
	}
	return width, height
}

func buildChromiumArgs(cfg Config, userDataDir string) []string {
	winW, winH := alignedWindowSize(cfg.Viewport)
	args := []string{
		"--remote-debugging-port=0",
		"--user-data-dir=" + userDataDir,
		fmt.Sprintf("--window-size=%d,%d", winW, winH),
		"--no-first-run",
		"--no-default-browser-check",
		"--disable-background-networking",
		"--disable-background-timer-throttling",
		"--disable-backgrounding-occluded-windows",
		"--disable-breakpad",
		"--disable-client-side-phishing-detection",
		"--disable-component-update",
		"--disable-default-apps",
		"--disable-dev-shm-usage",
		"--disable-extensions",
		"--disable-hang-monitor",
		"--disable-prompt-on-repost",
		"--disable-renderer-backgrounding",
		"--disable-sync",
		"--disable-translate",
		"--mute-audio",
		"--password-store=basic",
		"--use-mock-keychain",
	}
	if !cfg.Stealth {
		// Omit benchmark/test fingerprint flags in stealth mode.
		args = append(args,
			"--disable-ipc-flooding-protection",
			"--metrics-recording-only",
		)
	}
	if cfg.Headless {
		args = append(args, "--headless=new")
	}
	if cfg.Stealth {
		args = append(args, "--disable-blink-features=AutomationControlled")
	}
	if cfg.NoSandbox {
		args = append(args, "--no-sandbox")
	}
	if cfg.IgnoreCertErrors {
		args = append(args, "--ignore-certificate-errors")
	}
	if locale := normalizeBCP47Locale(cfg.Locale); locale != "" {
		args = append(args, "--lang="+locale)
	} else if cfg.Stealth {
		args = append(args, "--lang=en-US")
	}
	if cfg.SafeDialer != nil || cfg.BlockPrivateIPs {
		args = append(args, "--dns-prefetch-disable")
	}
	if cfg.SafeDialer != nil || cfg.BlockPrivateIPs || cfg.Stealth || strings.TrimSpace(cfg.Proxy) != "" {
		args = append(args,
			"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
			"--enforce-webrtc-ip-permission-check",
		)
	}
	if len(cfg.ExtraArgs) > 0 {
		args = append(args, cfg.ExtraArgs...)
	}
	return args
}

const (
	devToolsPrefix           = "DevTools listening on "
	devToolsMaxStartupBufLen = 64 << 10 // 64 KiB cap during startup
)

// devToolsScanner implements io.Writer for Chromium's stderr, extracting the
// DevTools WebSocket URL without blocking stderr writes. Once the DevTools URL
// is extracted, subsequent writes discard immediately via an atomic fast path.
type devToolsScanner struct {
	found atomic.Bool

	mu      sync.Mutex
	buf     bytes.Buffer
	wsCh    chan string
	tail    []string
	maxTail int
}

func newDevToolsScanner() *devToolsScanner {
	return &devToolsScanner{
		wsCh:    make(chan string, 1),
		maxTail: 32,
	}
}

func (s *devToolsScanner) Write(p []byte) (int, error) {
	if s.found.Load() {
		return len(p), nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.found.Load() {
		return len(p), nil
	}

	remaining := p
	for len(remaining) > 0 && !s.found.Load() {
		chunk := remaining
		if len(chunk) > devToolsMaxStartupBufLen {
			chunk = chunk[:devToolsMaxStartupBufLen]
		}
		remaining = remaining[len(chunk):]

		s.buf.Write(chunk)
		for {
			data := s.buf.Bytes()
			idx := bytes.IndexByte(data, '\n')
			if idx < 0 {
				break
			}
			line := strings.TrimSpace(string(data[:idx]))
			s.buf.Next(idx + 1)
			s.consumeLineLocked(line)
			if s.found.Load() {
				s.buf.Reset()
				return len(p), nil
			}
		}
		if s.buf.Len() > devToolsMaxStartupBufLen {
			// Retain trailing half so a split devToolsPrefix across chunk
			// boundaries still matches while capping startup memory at 64 KiB.
			keep := devToolsMaxStartupBufLen / 2
			data := s.buf.Bytes()
			trimmed := append([]byte(nil), data[len(data)-keep:]...)
			s.buf.Reset()
			s.buf.Write(trimmed)
		}
	}
	return len(p), nil
}

func (s *devToolsScanner) consumeLineLocked(line string) {
	if line == "" {
		return
	}
	if len(s.tail) >= s.maxTail {
		copy(s.tail, s.tail[1:])
		s.tail[len(s.tail)-1] = line
	} else {
		s.tail = append(s.tail, line)
	}
	if !s.found.Load() {
		if pos := strings.Index(line, devToolsPrefix); pos >= 0 {
			wsURL := strings.TrimSpace(line[pos+len(devToolsPrefix):])
			if wsURL != "" {
				s.found.Store(true)
				s.wsCh <- wsURL
			}
		}
	}
}

func (s *devToolsScanner) tailString() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buf.Len() > 0 {
		sc := bufio.NewScanner(bytes.NewReader(s.buf.Bytes()))
		for sc.Scan() {
			s.consumeLineLocked(strings.TrimSpace(sc.Text()))
		}
		s.buf.Reset()
	}
	return strings.Join(s.tail, " | ")
}
