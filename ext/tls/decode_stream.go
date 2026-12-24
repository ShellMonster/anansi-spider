package tls

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/pool"
)

type streamBodyCloser struct {
	reader        io.Reader
	closeDecoders func() error
	rawBody       io.ReadCloser
	releaseClient func()
	cancel        context.CancelFunc

	maxBodyBytes  int64
	truncateOnMax bool
	finalURL      string

	closed       atomic.Bool
	eofReached   atomic.Bool
	cancelOnce   sync.Once
	rawCloseOnce sync.Once
	rawCloseErr  error

	mu        sync.Mutex
	bytesRead int64 // guarded by mu
	exceeded  bool  // guarded by mu
	closeOnce sync.Once
	closeErr  error
}

func (s *streamBodyCloser) Read(p []byte) (int, error) {
	if s.closed.Load() {
		return 0, http.ErrBodyReadAfterClose
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return 0, http.ErrBodyReadAfterClose
	}
	if s.maxBodyBytes <= 0 {
		n, err := s.reader.Read(p)
		if errors.Is(err, io.EOF) {
			s.eofReached.Store(true)
		}
		return n, err
	}

	if s.exceeded {
		if s.truncateOnMax {
			return 0, io.EOF
		}
		return 0, &anansi.BodyTooLargeError{
			Limit: s.maxBodyBytes,
			URL:   s.finalURL,
		}
	}

	remaining := s.maxBodyBytes - s.bytesRead
	if remaining <= 0 {
		if s.truncateOnMax {
			s.exceeded = true
			return 0, io.EOF
		}
		var probe [1]byte
		n, err := s.reader.Read(probe[:])
		if n > 0 {
			s.exceeded = true
			return 0, &anansi.BodyTooLargeError{
				Limit: s.maxBodyBytes,
				URL:   s.finalURL,
			}
		}
		if errors.Is(err, io.EOF) {
			s.eofReached.Store(true)
			return 0, io.EOF
		}
		return 0, err
	}

	dst := p
	if s.truncateOnMax {
		if int64(len(dst)) > remaining {
			dst = dst[:remaining]
		}
	} else if remaining < math.MaxInt64 && int64(len(dst)) > remaining+1 {
		dst = dst[:remaining+1]
	}

	n, err := s.reader.Read(dst)
	if !s.truncateOnMax && int64(n) > remaining {
		s.exceeded = true
		return 0, &anansi.BodyTooLargeError{
			Limit: s.maxBodyBytes,
			URL:   s.finalURL,
		}
	}
	s.bytesRead += int64(n)
	if errors.Is(err, io.EOF) {
		s.eofReached.Store(true)
	}
	return n, err
}

func (s *streamBodyCloser) cancelReq() {
	s.cancelOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
	})
}

func (s *streamBodyCloser) closeRawBody(drain bool) error {
	s.rawCloseOnce.Do(func() {
		if s.rawBody == nil {
			return
		}
		if drain {
			s.rawCloseErr = pool.DrainAndClose(s.rawBody, keepAliveDrainLimit)
		} else {
			s.rawCloseErr = s.rawBody.Close()
		}
	})
	return s.rawCloseErr
}

func (s *streamBodyCloser) Close() error {
	s.closed.Store(true)

	// If EOF has not been reached, a concurrent Read may be blocked inside
	// rawBody.Read while holding s.mu. Cancel the request context first to
	// abort blocked socket reads, then close rawBody immediately (without
	// draining) before acquiring s.mu.
	if !s.eofReached.Load() {
		s.cancelReq()
		_ = s.closeRawBody(false)
	}

	s.closeOnce.Do(func() {
		s.mu.Lock()
		var decErr error
		if s.closeDecoders != nil {
			decErr = s.closeDecoders()
		}
		s.mu.Unlock()

		// Now that s.closed is true and any in-flight Read has exited s.mu,
		// drain up to 64 KiB before closing rawBody when EOF was reached so
		// HTTP keep-alive connections can be reused cleanly.
		rawErr := s.closeRawBody(true)

		if s.releaseClient != nil {
			s.releaseClient()
		}
		s.cancelReq()
		s.closeErr = errors.Join(decErr, rawErr)
	})
	return s.closeErr
}

// buildAnansiResponse decodes rawResp (protecting against decompression bombs
// via post-decompression MaxBodyBytes enforcement), drains up to 64 KiB on close
// for keep-alive reuse, and handles both BodyBuffered and BodyStream modes.
func buildAnansiResponse(
	req *anansi.Request,
	method string,
	targetIP string,
	rawResp *rawResponse,
	maxBodyBytes int64,
	truncateOnMax bool,
	bufPool *pool.BufferPool,
	cancel context.CancelFunc,
) (*anansi.Response, error) {
	respHeaders := rawResp.headers
	if respHeaders == nil {
		respHeaders = make(http.Header)
	}

	decodedReader, single, closeDecoders, decoded, err := openDecodedStreamInternal(
		method,
		rawResp.statusCode,
		rawResp.contentLength,
		rawResp.uncompressed,
		respHeaders,
		rawResp.body,
	)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		if rawResp.body != nil {
			_ = rawResp.body.Close()
		}
		if rawResp.release != nil {
			rawResp.release()
		}
		return nil, err
	}
	if decoded {
		respHeaders.Del("Content-Encoding")
		respHeaders.Del("Content-Length")
	}

	if req.BodyMode == anansi.BodyStream {
		if single != nil {
			closeDecoders = single.Close
		}
		return buildStreamResponse(req, targetIP, rawResp, respHeaders, decodedReader, closeDecoders, maxBodyBytes, truncateOnMax, cancel), nil
	}

	return buildBufferedResponse(
		req,
		method,
		targetIP,
		rawResp,
		respHeaders,
		decodedReader,
		single,
		closeDecoders,
		decoded,
		maxBodyBytes,
		truncateOnMax,
		bufPool,
		cancel,
	)
}

func buildStreamResponse(
	req *anansi.Request,
	targetIP string,
	rawResp *rawResponse,
	respHeaders http.Header,
	decodedReader io.Reader,
	closeDecoders func() error,
	maxBodyBytes int64,
	truncateOnMax bool,
	cancel context.CancelFunc,
) *anansi.Response {
	stream := &streamBodyCloser{
		reader:        decodedReader,
		closeDecoders: closeDecoders,
		rawBody:       rawResp.body,
		releaseClient: rawResp.release,
		cancel:        cancel,
		maxBodyBytes:  maxBodyBytes,
		truncateOnMax: truncateOnMax,
		finalURL:      rawResp.finalURL,
	}
	resp := &anansi.Response{
		Request:    req,
		StatusCode: rawResp.statusCode,
		URL:        rawResp.finalURL,
		Headers:    respHeaders,
		BodyStream: stream,
		Elapsed:    rawResp.elapsed,
		EgressIP:   rawResp.egressIP,
		TargetIP:   targetIP,
	}
	if maxBodyBytes > 0 {
		resp.SetMaxJSONBytes(maxBodyBytes)
	}
	return resp
}
