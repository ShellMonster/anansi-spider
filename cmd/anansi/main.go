package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
)

// Version is set at build time via -ldflags "-X main.Version=...".
var Version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printRootHelp(stdout)
		return 0
	}

	switch args[0] {
	case "version", "-v", "--version":
		fmt.Fprintf(stdout, "anansi %s (%s)\n", Version, runtime.Version())
		return 0
	case "help", "-h", "--help":
		return runHelp(args[1:], stdout, stderr)
	case "replay":
		return runReplay(ctx, args[1:], stdin, stdout, stderr)
	case "inspect":
		return runInspect(ctx, args[1:], stdin, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "anansi: unknown command %q\n\n", args[0])
		printRootHelp(stderr)
		return 2
	}
}

func runHelp(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printRootHelp(stdout)
		return 0
	}
	switch args[0] {
	case "version":
		fmt.Fprintln(stdout, "Usage: anansi version")
		fmt.Fprintln(stdout, "\nPrint the anansi CLI version and Go runtime version.")
		return 0
	case "replay":
		printReplayHelp(stdout)
		return 0
	case "inspect":
		printInspectHelp(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "anansi help: unknown command %q\n", args[0])
		return 2
	}
}

func printRootHelp(w io.Writer) {
	fmt.Fprint(w, `Anansi Spider CLI

Usage:
  anansi <command> [flags]

Commands:
  version    Print version and Go runtime information
  replay     Validate, deduplicate, or replay JSONL dead-letter / request files
  inspect    Inspect DLQ, checkpoint, or VCR WireEnvelope / JSONL files
  help       Show help for a command

Run "anansi help <command>" for command-specific flags.
`)
}

func printReplayHelp(w io.Writer) {
	fmt.Fprint(w, `Usage: anansi replay -input <path|-> [flags]

Reads JSONL files containing anansi.DeadLetterRecord, versioned
anansi.WireEnvelope, or raw anansi.Request lines, validates URLs and canonical
fingerprints, optionally deduplicates and writes normalized replay requests, or
executes them through an AirSpider Engine.

Flags:
  -input string       Path to JSONL dead-letter or request file ('-' for stdin)
  -output string      Write normalized replay requests as JSONL ('-' for stdout)
  -wire               Wrap -output requests in versioned WireEnvelope JSON
  -validate-only      Validate input records without writing output or executing
  -dedup              Deduplicate requests by canonical fp1: fingerprint (default true)
  -reset-id           Assign fresh UUIDv7 Request.ID values when replaying (default true)
  -spider string      Filter DeadLetterRecord lines to a specific spider name
  -limit int          Maximum number of requests to emit/replay (0 = unlimited)
  -execute            Replay validated requests through anansi.NewAirSpider
  -out-dir string     Output directory for JSONL replay results when -execute is set (default "./anansi-replay-out")
  -concurrency int    Worker concurrency when -execute is set (default 4)
  -timeout duration   Overall timeout when -execute is set (default 30s)
  -log-level string   Log level: debug, info, warn, error (default "info")
`)
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info", "":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid -log-level %q (want debug, info, warn, or error)", raw)
	}
}
