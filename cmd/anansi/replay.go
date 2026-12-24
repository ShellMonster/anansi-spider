package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	maxLineBytes = 4 << 20 // 4 MiB max JSONL line length
)

type replaySummary struct {
	TotalLines int
	Valid      int
	Emitted    int
	Duplicates int
	Filtered   int
	Invalid    int
}

type replayScanOptions struct {
	spiderFilter string
	dedup        bool
	resetID      bool
	limit        int
	logger       *slog.Logger
}

func runReplay(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		inputPath       string
		outputPath      string
		wireOut         bool
		validateOnly    bool
		dedup           bool
		resetID         bool
		spiderFilter    string
		limit           int
		execute         bool
		blockPrivateIPs bool
		outDir          string
		concurrency     int
		timeout         time.Duration
		logLevelStr     string
	)

	fs.StringVar(&inputPath, "input", "", "path to JSONL dead-letter or request file ('-' for stdin)")
	fs.StringVar(&outputPath, "output", "", "write normalized replay requests as JSONL ('-' for stdout)")
	fs.BoolVar(&wireOut, "wire", false, "wrap -output requests in versioned WireEnvelope JSON")
	fs.BoolVar(&validateOnly, "validate-only", false, "validate input records without writing output or executing")
	fs.BoolVar(&dedup, "dedup", true, "deduplicate requests by canonical fingerprint")
	fs.BoolVar(&resetID, "reset-id", true, "assign fresh UUIDv7 Request.ID values")
	fs.StringVar(&spiderFilter, "spider", "", "filter DeadLetterRecord lines by spider name")
	fs.IntVar(&limit, "limit", 0, "maximum number of requests to emit/replay (0 = unlimited)")
	fs.BoolVar(&execute, "execute", false, "replay validated requests through anansi.NewAirSpider")
	fs.BoolVar(&blockPrivateIPs, "block-private-ips", true, "block private, loopback, and metadata IPs via SafeDialer when -execute is set")
	fs.StringVar(&outDir, "out-dir", "./anansi-replay-out", "output directory for JSONL replay results when -execute is set")
	fs.IntVar(&concurrency, "concurrency", 4, "worker concurrency when -execute is set")
	fs.DurationVar(&timeout, "timeout", 30*time.Second, "overall timeout when -execute is set")
	fs.StringVar(&logLevelStr, "log-level", "info", "log level (debug, info, warn, error)")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if strings.TrimSpace(inputPath) == "" {
		fmt.Fprintln(stderr, "anansi replay: -input is required")
		return 2
	}
	if validateOnly && (outputPath != "" || execute) {
		fmt.Fprintln(stderr, "anansi replay: -validate-only cannot be combined with -output or -execute")
		return 2
	}
	if limit < 0 {
		fmt.Fprintln(stderr, "anansi replay: -limit must be >= 0")
		return 2
	}
	if concurrency <= 0 {
		fmt.Fprintln(stderr, "anansi replay: -concurrency must be > 0")
		return 2
	}

	level, err := parseLogLevel(logLevelStr)
	if err != nil {
		fmt.Fprintf(stderr, "anansi replay: %v\n", err)
		return 2
	}
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))

	var reader io.Reader
	if inputPath == "-" {
		reader = stdin
	} else {
		f, err := os.Open(inputPath)
		if err != nil {
			logger.Error("failed to open input file", slog.String("path", inputPath), slog.Any("err", err))
			return 1
		}
		defer f.Close()
		reader = f
	}

	scanOpts := replayScanOptions{
		spiderFilter: spiderFilter,
		dedup:        dedup,
		resetID:      resetID,
		limit:        limit,
		logger:       logger,
	}

	// Stream directly into replaySpider.Seed when -execute is requested without
	// materializing all requests in RAM (F-12). If -output is also requested,
	// tee each normalized request inline to the output writer while streaming.
	if execute {
		var outWriter *jsonlRequestWriter
		if outputPath != "" {
			var openErr error
			outWriter, openErr = openJSONLRequestWriter(outputPath, stdout, wireOut)
			if openErr != nil {
				logger.Error("failed opening replay output", slog.String("path", outputPath), slog.Any("err", openErr))
				return 1
			}
			defer func() {
				if outWriter != nil {
					_ = outWriter.Close()
				}
			}()
		}

		summary, execErr := executeReplayStream(ctx, reader, scanOpts, outWriter, outDir, concurrency, timeout, blockPrivateIPs)
		logReplaySummary(logger, summary)
		if outWriter != nil {
			if closeErr := outWriter.Close(); closeErr != nil {
				logger.Error("failed closing replay output", slog.String("path", outputPath), slog.Any("err", closeErr))
				return 1
			}
			outWriter = nil
			logger.Info("wrote normalized replay requests",
				slog.String("output", outputPath),
				slog.Int("count", summary.Emitted),
				slog.Bool("wire", wireOut),
			)
		}
		if execErr != nil {
			logger.Error("replay execution failed", slog.Any("err", execErr))
			return 1
		}
		if summary.Invalid > 0 {
			return 1
		}
		logger.Info("replay execution completed",
			slog.Int("requests", summary.Emitted),
			slog.String("out_dir", outDir),
		)
		return 0
	}

	// Non-execute modes (-validate-only, -output, or summary-only): stream line
	// by line with O(1) request memory (zero []*Request accumulation, F-12).
	var outWriter *jsonlRequestWriter
	if outputPath != "" {
		var openErr error
		outWriter, openErr = openJSONLRequestWriter(outputPath, stdout, wireOut)
		if openErr != nil {
			logger.Error("failed opening replay output", slog.String("path", outputPath), slog.Any("err", openErr))
			return 1
		}
		defer func() {
			if outWriter != nil {
				_ = outWriter.Close()
			}
		}()
	}

	var emitFn func(*anansi.Request) error
	if outWriter != nil {
		emitFn = outWriter.WriteRequest
	}
	summary, readErr := scanJSONLStream(ctx, reader, scanOpts, emitFn)
	if readErr != nil {
		logger.Error("failed reading input", slog.Any("err", readErr))
		return 1
	}
	if outWriter != nil {
		if closeErr := outWriter.Close(); closeErr != nil {
			logger.Error("failed closing replay output", slog.String("path", outputPath), slog.Any("err", closeErr))
			return 1
		}
		outWriter = nil
	}

	logReplaySummary(logger, summary)

	if summary.Invalid > 0 {
		return 1
	}
	if validateOnly || outputPath == "" {
		fmt.Fprintf(stdout, "valid=%d emitted=%d duplicates=%d filtered=%d invalid=%d\n",
			summary.Valid, summary.Emitted, summary.Duplicates, summary.Filtered, summary.Invalid)
		return 0
	}

	logger.Info("wrote normalized replay requests",
		slog.String("output", outputPath),
		slog.Int("count", summary.Emitted),
		slog.Bool("wire", wireOut),
	)
	return 0
}

func logReplaySummary(logger *slog.Logger, summary replaySummary) {
	logger.Info("replay input processed",
		slog.Int("total_lines", summary.TotalLines),
		slog.Int("valid", summary.Valid),
		slog.Int("emitted", summary.Emitted),
		slog.Int("duplicates", summary.Duplicates),
		slog.Int("filtered", summary.Filtered),
		slog.Int("invalid", summary.Invalid),
	)
}

func scanJSONLStream(
	ctx context.Context,
	r io.Reader,
	opts replayScanOptions,
	onEmit func(*anansi.Request) error,
) (replaySummary, error) {
	var (
		summary replaySummary
		filter  *anansi.MemorySetFilter
	)
	if opts.dedup {
		filter = anansi.NewMemorySetFilter()
		defer filter.Close()
	}

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), maxLineBytes)

	lineNum := 0
	for scanner.Scan() {
		if opts.limit > 0 && summary.Emitted >= opts.limit {
			break
		}
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		lineNum++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		summary.TotalLines++

		req, spiderName, err := decodeRequestLine(raw)
		if err != nil {
			summary.Invalid++
			opts.logger.Warn("invalid record line", slog.Int("line", lineNum), slog.Any("err", err))
			continue
		}
		if opts.spiderFilter != "" && spiderName != opts.spiderFilter {
			summary.Filtered++
			continue
		}

		fp, err := validateAndNormalizeRequest(req, opts.resetID)
		if err != nil {
			summary.Invalid++
			opts.logger.Warn("invalid request", slog.Int("line", lineNum), slog.Any("err", err))
			continue
		}
		summary.Valid++

		if filter != nil {
			seen, err := filter.ContainsBatch(ctx, []string{fp})
			if err != nil {
				return summary, err
			}
			if seen[0] {
				summary.Duplicates++
				continue
			}
			if err := filter.AddBatch(ctx, []string{fp}); err != nil {
				return summary, err
			}
		}

		summary.Emitted++
		if onEmit != nil {
			if err := onEmit(req); err != nil {
				return summary, err
			}
		}
		if opts.limit > 0 && summary.Emitted >= opts.limit {
			break
		}
	}
	if err := scanner.Err(); err != nil {
		return summary, err
	}
	return summary, nil
}
