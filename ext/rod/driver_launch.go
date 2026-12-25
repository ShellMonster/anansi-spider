package rod

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/go-rod/rod/lib/launcher"
)

const (
	chromeWindowChromeHeight  = 88
	chromeVersionProbeTimeout = 2 * time.Second
)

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

func hasCLIFlag(args []string, flag string) bool {
	exact := strings.ToLower(strings.TrimSpace(flag))
	if exact == "" {
		return false
	}
	prefix := exact + "="
	for _, a := range args {
		lower := strings.ToLower(strings.TrimSpace(a))
		if lower == exact || strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// parseChromeMajorVersion extracts the Chrome/Chromium major version token
// (e.g. "156") from `<binPath> --version` output such as
// "Google Chrome for Testing 156.0.8078.4" or "Chromium 128.0.6613.119 snap".
func parseChromeMajorVersion(versionOutput string) string {
	for _, field := range strings.Fields(versionOutput) {
		token := field
		if slash := strings.LastIndexByte(token, '/'); slash >= 0 {
			token = token[slash+1:]
		}
		parts := strings.Split(token, ".")
		if len(parts) < 3 {
			continue
		}
		allDigits := true
		for _, p := range parts {
			if p == "" {
				allDigits = false
				break
			}
			for i := 0; i < len(p); i++ {
				if p[i] < '0' || p[i] > '9' {
					allDigits = false
					break
				}
			}
			if !allDigits {
				break
			}
		}
		if !allDigits {
			continue
		}
		if major, err := strconv.Atoi(parts[0]); err == nil && major > 0 {
			return parts[0]
		}
	}
	return ""
}

func platformReducedChromeUA(goos, major string) string {
	major = strings.TrimSpace(major)
	if major == "" {
		return ""
	}
	if n, err := strconv.Atoi(major); err != nil || n <= 0 {
		return ""
	}
	var platform string
	switch goos {
	case "darwin":
		platform = "Macintosh; Intel Mac OS X 10_15_7"
	case "windows":
		platform = "Windows NT 10.0; Win64; x64"
	default:
		platform = "X11; Linux x86_64"
	}
	return fmt.Sprintf(
		"Mozilla/5.0 (%s) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/%s.0.0.0 Safari/537.36",
		platform,
		major,
	)
}

func probeChromiumMajorVersion(ctx context.Context, binPath string) string {
	binPath = strings.TrimSpace(binPath)
	if binPath == "" {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, chromeVersionProbeTimeout)
	defer cancel()
	out, err := exec.CommandContext(probeCtx, binPath, "--version").Output()
	if err != nil {
		return ""
	}
	return parseChromeMajorVersion(string(out))
}

func (f *rodFactory) resolveStealthProcessUA(ctx context.Context, binPath string) string {
	if !f.cfg.Stealth || strings.TrimSpace(f.cfg.UserAgent) != "" || hasCLIFlag(f.cfg.ExtraArgs, "--user-agent") {
		return ""
	}
	f.stealthUAMu.Lock()
	if f.stealthUAProbed {
		ua := f.stealthUA
		f.stealthUAMu.Unlock()
		return ua
	}
	f.stealthUAMu.Unlock()

	major := probeChromiumMajorVersion(ctx, binPath)
	ua := platformReducedChromeUA(runtime.GOOS, major)
	if ctx == nil || ctx.Err() == nil {
		f.stealthUAMu.Lock()
		f.stealthUA = ua
		f.stealthUAProbed = true
		f.stealthUAMu.Unlock()
	}
	return ua
}

type chromiumWebRTCPrefs struct {
	IPHandlingPolicy      string `json:"ip_handling_policy"`
	MultipleRoutesEnabled bool   `json:"multiple_routes_enabled"`
	NonProxiedUDPEnabled  bool   `json:"nonproxied_udp_enabled"`
}

type chromiumPreferences struct {
	WebRTC *chromiumWebRTCPrefs `json:"webrtc,omitempty"`
}

func shouldRestrictWebRTC(cfg Config) bool {
	return cfg.SafeDialer != nil || cfg.BlockPrivateIPs || cfg.Stealth || strings.TrimSpace(cfg.Proxy) != ""
}

// seedChromiumPreferences pre-populates <userDataDir>/Default/Preferences when
// WebRTC non-proxied UDP suppression is required. Modern Chrome/Chrome for
// Testing builds ignore --force-webrtc-ip-handling-policy alone for srflx ICE
// candidates unless the corresponding profile preference keys are set.
func seedChromiumPreferences(userDataDir string, cfg Config) error {
	if !shouldRestrictWebRTC(cfg) {
		return nil
	}
	if strings.TrimSpace(userDataDir) == "" {
		return errors.New("rod: empty user-data-dir for chromium preferences")
	}
	defaultDir := filepath.Join(userDataDir, "Default")
	if err := os.MkdirAll(defaultDir, 0o700); err != nil {
		return fmt.Errorf("rod: create chromium Default profile dir: %w", err)
	}
	prefs := chromiumPreferences{
		WebRTC: &chromiumWebRTCPrefs{
			IPHandlingPolicy:      "disable_non_proxied_udp",
			MultipleRoutesEnabled: false,
			NonProxiedUDPEnabled:  false,
		},
	}
	data, err := json.Marshal(prefs)
	if err != nil {
		return fmt.Errorf("rod: marshal chromium preferences: %w", err)
	}
	prefsPath := filepath.Join(defaultDir, "Preferences")
	if err := os.WriteFile(prefsPath, data, 0o600); err != nil {
		return fmt.Errorf("rod: write chromium preferences: %w", err)
	}
	return nil
}

func buildChromiumArgs(cfg Config, userDataDir string) []string {
	return buildChromiumArgsWithUA(cfg, userDataDir, "")
}

func buildChromiumArgsWithUA(cfg Config, userDataDir, probedStealthUA string) []string {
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
		if !hasCLIFlag(cfg.ExtraArgs, "--user-agent") {
			ua := sanitizeHeadlessUserAgent(cfg.UserAgent)
			if ua == "" {
				ua = sanitizeHeadlessUserAgent(probedStealthUA)
			}
			if ua != "" {
				args = append(args, "--user-agent="+ua)
			}
		}
	}
	if cfg.NoSandbox {
		args = append(args, "--no-sandbox")
	}
	if cfg.IgnoreCertErrors {
		args = append(args, "--ignore-certificate-errors")
	}
	effectiveLang := resolveEffectiveLocaleForMode(cfg.Locale, "", cfg.Stealth)
	if effectiveLang != "" {
		args = append(args, "--lang="+effectiveLang)
		if cfg.Stealth && !hasCLIFlag(cfg.ExtraArgs, "--accept-lang") {
			args = append(args, "--accept-lang="+strings.Join(localeLanguages(effectiveLang), ","))
		}
	}
	if cfg.SafeDialer != nil || cfg.BlockPrivateIPs {
		args = append(args, "--dns-prefetch-disable")
	}
	if shouldRestrictWebRTC(cfg) {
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
