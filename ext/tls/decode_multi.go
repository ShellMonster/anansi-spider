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
)

// openDecodedStream wraps raw in pooled decompressors matching Content-Encoding.
// It skips decompression on bodyless responses and treats 0-byte chunked
// compressed responses cleanly as an empty body without returning an error.
func openDecodedStream(
	method string,
	statusCode int,
	contentLength int64,
	uncompressed bool,
	headers http.Header,
	raw io.ReadCloser,
) (reader io.Reader, closeDecoders func() error, decoded bool, err error) {
	rd, single, closer, dec, openErr := openDecodedStreamInternal(method, statusCode, contentLength, uncompressed, headers, raw)
	if openErr != nil {
		return nil, nil, false, openErr
	}
	if single != nil {
		return single, single.Close, dec, nil
	}
	return rd, closer, dec, nil
}

func openDecodedStreamInternal(
	method string,
	statusCode int,
	contentLength int64,
	uncompressed bool,
	headers http.Header,
	raw io.ReadCloser,
) (reader io.Reader, single *singleLayerDecoder, closeDecoders func() error, decoded bool, err error) {
	if raw == nil {
		return http.NoBody, nil, nil, false, nil
	}
	if uncompressed || hasNoResponseBody(method, statusCode, contentLength) {
		return raw, nil, nil, false, nil
	}

	singleEnc, encodings, unsupported, parseErr := parseContentEncodingsFast(headers)
	if parseErr != nil {
		return nil, nil, nil, false, parseErr
	}
	if unsupported || (singleEnc == "" && len(encodings) == 0) {
		return raw, nil, nil, false, nil
	}

	if singleEnc != "" {
		return openSingleLayerDecoder(singleEnc, raw)
	}

	// Multi-layer path (2..3 encodings applied in reverse RFC 9110 §8.4 order).
	pr := &prefixedReader{r: raw}
	n, peekErr := io.ReadFull(raw, pr.buf[:1])
	if n == 0 {
		if errors.Is(peekErr, io.EOF) {
			return http.NoBody, nil, nil, true, nil
		}
		if peekErr != nil {
			return nil, nil, nil, false, fmt.Errorf("anansi/tls: peek compressed response body: %w", peekErr)
		}
	}
	pr.n = n

	var cur io.Reader = pr
	var closers []func() error
	var (
		cleanupOnce sync.Once
		cleanupErr  error
	)
	cleanup := func() error {
		cleanupOnce.Do(func() {
			var joined error
			for i := len(closers) - 1; i >= 0; i-- {
				if cerr := closers[i](); cerr != nil {
					joined = errors.Join(joined, cerr)
				}
			}
			pr.detach()
			cleanupErr = joined
		})
		return cleanupErr
	}

	eofReached := &atomic.Bool{}
	for i := len(encodings) - 1; i >= 0; i-- {
		nextReader, closer, openErr := wrapMultiLayerDecoder(encodings[i], cur, eofReached)
		if openErr != nil {
			_ = cleanup()
			return nil, nil, nil, false, openErr
		}
		cur = nextReader
		if closer != nil {
			closers = append(closers, closer)
		}
	}

	return &eofTrackingReader{r: cur, eof: eofReached}, nil, cleanup, true, nil
}

func wrapMultiLayerDecoder(enc string, src io.Reader, _ *atomic.Bool) (io.Reader, func() error, error) {
	switch enc {
	case "br":
		br := brotli.NewReader(src)
		return br, func() error { return br.Reset(nil) }, nil

	case "zstd":
		zr, err := newCappedZstdDecoder(src)
		if err != nil {
			return nil, nil, fmt.Errorf("anansi/tls: init zstd decoder: %w", err)
		}
		return zr, func() error {
			zr.Close()
			return nil
		}, nil

	case "gzip", "x-gzip":
		gz, err := gzip.NewReader(src)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return http.NoBody, nil, nil
			}
			return nil, nil, fmt.Errorf("anansi/tls: init gzip decoder: %w", err)
		}
		return gz, gz.Close, nil

	case "deflate":
		hdr := &prefixedReader{r: src}
		n, peekErr := io.ReadFull(src, hdr.buf[:2])
		if n == 0 {
			if errors.Is(peekErr, io.EOF) {
				return http.NoBody, nil, nil
			}
			return nil, nil, fmt.Errorf("anansi/tls: peek deflate stream: %w", peekErr)
		}
		if peekErr != nil && !errors.Is(peekErr, io.ErrUnexpectedEOF) && !errors.Is(peekErr, io.EOF) {
			return nil, nil, fmt.Errorf("anansi/tls: peek deflate stream: %w", peekErr)
		}
		hdr.n = n
		zr, initErr := zlib.NewReader(hdr)
		if initErr == nil {
			return zr, func() error {
				err := zr.Close()
				hdr.detach()
				return err
			}, nil
		}
		if errors.Is(initErr, io.EOF) {
			hdr.detach()
			return http.NoBody, nil, nil
		}
		if errors.Is(initErr, zlib.ErrHeader) {
			hdr.off = 0
			fr := flate.NewReader(hdr)
			return fr, func() error {
				err := fr.Close()
				hdr.detach()
				return err
			}, nil
		}
		hdr.detach()
		return nil, nil, fmt.Errorf("anansi/tls: init deflate decoder: %w", initErr)

	default:
		return src, nil, nil
	}
}
