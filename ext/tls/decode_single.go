package tls

import (
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

const (
	decKindNone uint8 = iota
	decKindBrotli
	decKindZstd
	decKindGzip
	decKindZlib
	decKindFlate
)

var singleDecoderPool = sync.Pool{
	New: func() any { return new(singleLayerDecoder) },
}

// singleLayerDecoder avoids []string, map, closure, and extra wrapper
// allocations for the common 1-layer Content-Encoding case while preserving
// strict EOF-only pool-return invariants.
type singleLayerDecoder struct {
	kind      uint8
	prefix    prefixedReader
	reader    io.Reader
	bytesRead int64
	eof       atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

func (s *singleLayerDecoder) Read(dst []byte) (int, error) {
	if s.reader == nil {
		return 0, io.EOF
	}
	n, err := s.reader.Read(dst)
	s.bytesRead += int64(n)
	if errors.Is(err, io.EOF) {
		s.eof.Store(true)
	}
	return n, err
}

func (s *singleLayerDecoder) Close() error {
	s.closeOnce.Do(func() {
		eof := s.eof.Load()
		switch s.kind {
		case decKindBrotli:
			if br, ok := s.reader.(*brotli.Reader); ok && br != nil {
				err := br.Reset(nil)
				if err == nil && eof {
					brotliReaderPool.Put(br)
				}
				s.closeErr = err
			}
		case decKindZstd:
			if zr, ok := s.reader.(*zstd.Decoder); ok && zr != nil {
				if !eof || s.bytesRead > maxReturnCap {
					zr.Close()
				} else if err := zr.Reset(nil); err != nil {
					zr.Close()
					s.closeErr = err
				} else {
					zstdDecoderPool.Put(zr)
				}
			}
		case decKindGzip:
			if gz, ok := s.reader.(*gzip.Reader); ok && gz != nil {
				err := gz.Close()
				if err == nil && eof {
					gzipReaderPool.Put(gz)
				}
				s.closeErr = err
			}
		case decKindZlib:
			if zr, ok := s.reader.(zlibReadCloser); ok && zr != nil {
				err := zr.Close()
				s.prefix.detach()
				if err == nil && eof {
					zlibReaderPool.Put(zr)
				}
				s.closeErr = err
			}
		case decKindFlate:
			if fr, ok := s.reader.(io.ReadCloser); ok && fr != nil {
				s.closeErr = fr.Close()
				s.prefix.detach()
			}
		}
		s.prefix.detach()
		s.reader = nil
		s.kind = decKindNone
	})
	return s.closeErr
}

// releaseSingleLayerDecoder resets s and returns it to singleDecoderPool.
// It MUST only be called by an exclusive synchronous owner (buildBufferedResponse)
// after s.Close() has completed and no other reference to s exists.
func releaseSingleLayerDecoder(s *singleLayerDecoder) {
	if s == nil {
		return
	}
	*s = singleLayerDecoder{}
	singleDecoderPool.Put(s)
}

func openSingleLayerDecoder(enc string, raw io.ReadCloser) (io.Reader, *singleLayerDecoder, func() error, bool, error) {
	s := singleDecoderPool.Get().(*singleLayerDecoder)
	*s = singleLayerDecoder{}
	s.prefix.r = raw

	peekLen := 1
	if enc == "deflate" {
		peekLen = 2
	}
	n, peekErr := io.ReadFull(raw, s.prefix.buf[:peekLen])
	if n == 0 {
		releaseSingleLayerDecoder(s)
		if errors.Is(peekErr, io.EOF) {
			return http.NoBody, nil, nil, true, nil
		}
		if peekErr != nil {
			return nil, nil, nil, false, fmt.Errorf("anansi/tls: peek compressed response body: %w", peekErr)
		}
		return http.NoBody, nil, nil, true, nil
	}
	if peekErr != nil && !errors.Is(peekErr, io.ErrUnexpectedEOF) && !errors.Is(peekErr, io.EOF) {
		releaseSingleLayerDecoder(s)
		return nil, nil, nil, false, fmt.Errorf("anansi/tls: peek compressed response body: %w", peekErr)
	}
	s.prefix.n = n

	switch enc {
	case "br":
		br := brotliReaderPool.Get().(*brotli.Reader)
		if err := br.Reset(&s.prefix); err != nil {
			releaseSingleLayerDecoder(s)
			return nil, nil, nil, false, fmt.Errorf("anansi/tls: init brotli decoder: %w", err)
		}
		s.kind = decKindBrotli
		s.reader = br
		return s, s, nil, true, nil

	case "zstd":
		zr, _ := zstdDecoderPool.Get().(*zstd.Decoder)
		if zr == nil {
			var err error
			zr, err = newCappedZstdDecoder(&s.prefix)
			if err != nil {
				releaseSingleLayerDecoder(s)
				return nil, nil, nil, false, fmt.Errorf("anansi/tls: init zstd decoder: %w", err)
			}
		} else if err := zr.Reset(&s.prefix); err != nil {
			zr.Close()
			releaseSingleLayerDecoder(s)
			return nil, nil, nil, false, fmt.Errorf("anansi/tls: reset zstd decoder: %w", err)
		}
		s.kind = decKindZstd
		s.reader = zr
		return s, s, nil, true, nil

	case "gzip", "x-gzip":
		gz := gzipReaderPool.Get().(*gzip.Reader)
		if err := gz.Reset(&s.prefix); err != nil {
			releaseSingleLayerDecoder(s)
			if errors.Is(err, io.EOF) {
				return http.NoBody, nil, nil, true, nil
			}
			return nil, nil, nil, false, fmt.Errorf("anansi/tls: init gzip decoder: %w", err)
		}
		s.kind = decKindGzip
		s.reader = gz
		return s, s, nil, true, nil

	case "deflate":
		zr, _ := zlibReaderPool.Get().(zlibReadCloser)
		var initErr error
		if zr == nil {
			var rc io.ReadCloser
			rc, initErr = zlib.NewReader(&s.prefix)
			if initErr == nil {
				zr = rc.(zlibReadCloser)
			}
		} else {
			initErr = zr.Reset(&s.prefix, nil)
		}
		if initErr == nil {
			s.kind = decKindZlib
			s.reader = zr
			return s, s, nil, true, nil
		}
		// Discard errored zlib.Reader (never return to pool).
		if errors.Is(initErr, io.EOF) {
			releaseSingleLayerDecoder(s)
			return http.NoBody, nil, nil, true, nil
		}
		if errors.Is(initErr, zlib.ErrHeader) {
			s.prefix.off = 0
			s.kind = decKindFlate
			s.reader = flate.NewReader(&s.prefix)
			return s, s, nil, true, nil
		}
		releaseSingleLayerDecoder(s)
		return nil, nil, nil, false, fmt.Errorf("anansi/tls: init deflate decoder: %w", initErr)

	default:
		releaseSingleLayerDecoder(s)
		return raw, nil, nil, false, nil
	}
}
