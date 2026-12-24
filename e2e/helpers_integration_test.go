//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	arod "github.com/ShellMonster/anansi-spider/ext/rod"
	goredis "github.com/redis/go-redis/v9"
)

// startEphemeralRedis connects to ANANSI_TEST_REDIS_ADDR if configured, or
// starts an isolated ephemeral local redis-server on a random loopback port.
// The returned closeClient function closes the Redis client immediately (useful
// before goroutine leak assertions); the server process is torn down on cleanup.
func startEphemeralRedis(t *testing.T) (goredis.UniversalClient, func()) {
	t.Helper()

	addr := strings.TrimSpace(os.Getenv("ANANSI_TEST_REDIS_ADDR"))
	if addr == "" {
		bin, err := exec.LookPath("redis-server")
		if err != nil {
			t.Skipf("redis-server not found in PATH and ANANSI_TEST_REDIS_ADDR unset: %v", err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("allocate ephemeral redis port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()

		dataDir := t.TempDir()
		cmd := exec.Command(bin,
			"--port", strconv.Itoa(port),
			"--bind", "127.0.0.1",
			"--save", "",
			"--appendonly", "no",
			"--dir", dataDir,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start ephemeral redis-server: %v", err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Signal(os.Interrupt)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				<-done
			}
		})
		addr = fmt.Sprintf("127.0.0.1:%d", port)
	}

	client := goredis.NewClient(&goredis.Options{
		Addr:        addr,
		DialTimeout: 3 * time.Second,
		ReadTimeout: 5 * time.Second,
	})
	closed := false
	closeClient := func() {
		if !closed {
			closed = true
			_ = client.Close()
		}
	}
	t.Cleanup(closeClient)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("redis-server at %s did not become ready: %v", addr, ctx.Err())
		}
		time.Sleep(25 * time.Millisecond)
	}

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
	return client, closeClient
}

// discoverChromium locates a local Chromium/Chrome executable using the same
// discovery order as ext/rod, skipping cleanly only when no browser is present.
func discoverChromium(t *testing.T) string {
	t.Helper()

	if envBin := strings.TrimSpace(os.Getenv("ANANSI_TEST_CHROMIUM")); envBin != "" {
		if info, err := os.Stat(envBin); err == nil && !info.IsDir() {
			return envBin
		}
		if found, err := exec.LookPath(envBin); err == nil {
			return found
		}
		t.Fatalf("ANANSI_TEST_CHROMIUM=%q not found", envBin)
	}

	for _, name := range []string{
		"chromium",
		"chromium-browser",
		"google-chrome",
		"google-chrome-stable",
		"chrome",
	} {
		if found, err := exec.LookPath(name); err == nil {
			return found
		}
	}

	for _, macPath := range []string{
		"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
		"/Applications/Chromium.app/Contents/MacOS/Chromium",
		"/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
	} {
		if info, err := os.Stat(macPath); err == nil && !info.IsDir() {
			return macPath
		}
	}

	t.Skip("no local Chromium/Chrome executable found; set ANANSI_TEST_CHROMIUM to run browser integration tests")
	return ""
}

func rodTestOptions(t *testing.T, extra ...arod.Option) []arod.Option {
	t.Helper()
	bin := discoverChromium(t)
	opts := []arod.Option{
		arod.WithExecutablePath(bin),
		arod.WithPoolSize(2),
		arod.WithMaxBrowsers(1),
		arod.WithWaitUntil(arod.WaitLoad),
		arod.WithRequestTimeout(15 * time.Second),
		arod.WithCloseTimeout(5 * time.Second),
	}
	opts = append(opts, extra...)
	return opts
}
