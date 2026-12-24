package main

import (
	"bufio"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"iter"
	"os"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type jsonlRequestWriter struct {
	file *os.File
	bw   *bufio.Writer
	wire bool
}

func openJSONLRequestWriter(outputPath string, stdout io.Writer, wire bool) (*jsonlRequestWriter, error) {
	var (
		w    io.Writer
		file *os.File
	)
	if outputPath == "-" {
		w = stdout
	} else {
		f, err := os.OpenFile(outputPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, err
		}
		file = f
		w = f
	}
	return &jsonlRequestWriter{
		file: file,
		bw:   bufio.NewWriterSize(w, 32<<10),
		wire: wire,
	}, nil
}

func (w *jsonlRequestWriter) WriteRequest(req *anansi.Request) error {
	var (
		line []byte
		err  error
	)
	if w.wire {
		line, err = anansi.MarshalWire(req)
	} else {
		line, err = json.Marshal(req, anansi.JSONMarshalOptions())
	}
	if err != nil {
		return err
	}
	if _, err := w.bw.Write(line); err != nil {
		return err
	}
	return w.bw.WriteByte('\n')
}

func (w *jsonlRequestWriter) Close() error {
	flushErr := w.bw.Flush()
	var closeErr error
	if w.file != nil {
		closeErr = w.file.Close()
		w.file = nil
	}
	return errors.Join(flushErr, closeErr)
}

type replayResultItem struct {
	RequestID  string `anansi:"request_id,unique" json:"request_id"`
	URL        string `anansi:"url" json:"url"`
	Method     string `anansi:"method" json:"method"`
	StatusCode int    `anansi:"status_code,update" json:"status_code"`
	BodyBytes  int    `anansi:"body_bytes,update" json:"body_bytes"`
	ElapsedMs  int64  `anansi:"elapsed_ms,update" json:"elapsed_ms"`
}

func (replayResultItem) TableName() string { return "replay_results" }

type streamingReplaySpider struct {
	reader    io.Reader
	opts      replayScanOptions
	outWriter *jsonlRequestWriter
	summary   replaySummary
}

func (s *streamingReplaySpider) Name() string { return "anansi-cli-replay" }

var errStopStream = errors.New("stop stream")

func (s *streamingReplaySpider) Seed(ctx context.Context) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		var stopped bool
		summary, err := scanJSONLStream(ctx, s.reader, s.opts, func(req *anansi.Request) error {
			if s.outWriter != nil {
				if wErr := s.outWriter.WriteRequest(req); wErr != nil {
					return wErr
				}
			}
			cp := req.CloneForAttempt()
			cp.Handler = "replay"
			// Normalize BodyMode to BodyBuffered so BodyStream DLQ records
			// report accurate BodyBytes and keep-alive connections stay clean (F-12).
			cp.BodyMode = anansi.BodyBuffered
			if !yield(cp, nil) {
				stopped = true
				return errStopStream
			}
			return nil
		})
		s.summary = summary
		if err != nil && !stopped && !errors.Is(err, errStopStream) {
			yield(nil, err)
		}
	}
}

func (s *streamingReplaySpider) Register(r *anansi.Router) {
	r.Handle("replay", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		return scope.EmitItem(replayResultItem{
			RequestID:  scope.Request().ID,
			URL:        resp.URL,
			Method:     scope.Request().Method,
			StatusCode: resp.StatusCode,
			BodyBytes:  len(resp.Body),
			ElapsedMs:  resp.Elapsed.Milliseconds(),
		})
	})
}

func executeReplayStream(
	ctx context.Context,
	reader io.Reader,
	opts replayScanOptions,
	outWriter *jsonlRequestWriter,
	outDir string,
	concurrency int,
	timeout time.Duration,
	blockPrivateIPs bool,
) (replaySummary, error) {
	runCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithBlockPrivateIPs(blockPrivateIPs))
	defer dl.Close()

	spider := &streamingReplaySpider{
		reader:    reader,
		opts:      opts,
		outWriter: outWriter,
	}

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithDownloader(dl),
		anansi.WithConcurrency(concurrency),
		anansi.WithPipeline(pipe),
		anansi.WithLogger(opts.logger),
		anansi.WithItemBatchSize(32),
		anansi.WithItemFlushInterval(50*time.Millisecond),
		anansi.WithPollInterval(20*time.Millisecond),
	)
	if err != nil {
		return spider.summary, err
	}
	defer eng.Close()

	if err := eng.Start(runCtx); err != nil {
		return spider.summary, err
	}
	return spider.summary, pipe.Close()
}
