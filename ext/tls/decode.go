package tls

import (
	"compress/gzip"
	"compress/zlib"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

const (
	maxContentEncodingLayers = 3       // Defeats CVE-2022-32206 chained Content-Encoding DoS
	maxZstdDecoderWindow     = 8 << 20 // 8 MiB (RFC 8878 §3.1.1.1.2, matches Chrome/Firefox HTTP zstd limit)
	maxZstdDecoderMemory     = 8 << 20 // 8 MiB cap on decoder window/in-memory buffers
)

// ErrTooManyContentEncodings is returned when a response declares more than
// maxContentEncodingLayers or repeats an encoding in Content-Encoding.
var ErrTooManyContentEncodings = errors.New("anansi/tls: excessive or duplicate content encodings")

type zlibReadCloser interface {
	io.ReadCloser
	zlib.Resetter
}

func newCappedZstdDecoder(src io.Reader) (*zstd.Decoder, error) {
	return zstd.NewReader(src,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(maxZstdDecoderWindow),
		zstd.WithDecoderMaxMemory(maxZstdDecoderMemory),
	)
}

var (
	brotliReaderPool = sync.Pool{
		New: func() any { return brotli.NewReader(nil) },
	}
	gzipReaderPool = sync.Pool{
		New: func() any { return new(gzip.Reader) },
	}
	zlibReaderPool  sync.Pool
	zstdDecoderPool = sync.Pool{
		New: func() any {
			zr, err := newCappedZstdDecoder(nil)
			if err != nil {
				return nil
			}
			return zr
		},
	}
)

// prefixedReader replays peeked bytes and implements io.ByteReader so stdlib
// compress/gzip and compress/zlib do not wrap it in a fresh 4 KiB bufio.Reader
// on every response, while allowing raw body reference clearing on close.
type prefixedReader struct {
	buf [256]byte
	off int
	n   int
	r   io.Reader
	err error
}

func (p *prefixedReader) Read(dst []byte) (int, error) {
	if p.off < p.n {
		n := copy(dst, p.buf[p.off:p.n])
		p.off += n
		return n, nil
	}
	if p.err != nil {
		return 0, p.err
	}
	if p.r == nil {
		return 0, io.EOF
	}
	return p.r.Read(dst)
}

func (p *prefixedReader) ReadByte() (byte, error) {
	if p.off < p.n {
		b := p.buf[p.off]
		p.off++
		return b, nil
	}
	if p.err != nil {
		return 0, p.err
	}
	if p.r == nil {
		return 0, io.EOF
	}
	for range maxConsecutiveEmpty {
		n, err := p.r.Read(p.buf[:])
		if n > 0 {
			p.off = 1
			p.n = n
			p.err = err
			return p.buf[0], nil
		}
		if err != nil {
			p.err = err
			return 0, err
		}
	}
	return 0, io.ErrNoProgress
}

func (p *prefixedReader) detach() {
	p.off = p.n
	p.r = nil
	p.err = nil
}

// hasNoResponseBody reports whether the HTTP response is guaranteed bodyless
// per RFC 9110 so decompression MUST be skipped.
func hasNoResponseBody(method string, statusCode int, contentLength int64) bool {
	if method == http.MethodHead || strings.EqualFold(strings.TrimSpace(method), http.MethodHead) {
		return true
	}
	if anansi.HasNoResponseBody(statusCode) {
		return true
	}
	if contentLength == 0 {
		return true
	}
	return false
}

type eofTrackingReader struct {
	r   io.Reader
	eof *atomic.Bool
}

func (e *eofTrackingReader) Read(dst []byte) (int, error) {
	n, err := e.r.Read(dst)
	if errors.Is(err, io.EOF) {
		e.eof.Store(true)
	}
	return n, err
}

func normalizeEncodingToken(raw string) string {
	switch raw {
	case "gzip", "deflate", "br", "zstd", "x-gzip", "identity", "":
		return raw
	}
	s := strings.TrimSpace(raw)
	switch s {
	case "gzip", "deflate", "br", "zstd", "x-gzip", "identity", "":
		return s
	}
	return strings.ToLower(s)
}

func canonicalEncodingName(enc string) string {
	if enc == "x-gzip" {
		return "gzip"
	}
	return enc
}

func isSupportedEncoding(enc string) bool {
	switch enc {
	case "gzip", "x-gzip", "deflate", "br", "zstd":
		return true
	default:
		return false
	}
}

// parseContentEncodingsFast extracts Content-Encoding tokens with zero heap
// allocations for the common 0-layer and 1-layer cases, enforcing the max layer
// count and rejecting duplicate encodings up front.
func parseContentEncodingsFast(headers http.Header) (single string, multi []string, unsupported bool, err error) {
	if headers == nil {
		return "", nil, false, nil
	}
	vals := headers["Content-Encoding"]
	if len(vals) == 0 {
		vals = headers.Values("Content-Encoding")
		if len(vals) == 0 {
			return "", nil, false, nil
		}
	}
	if len(vals) == 1 && strings.IndexByte(vals[0], ',') < 0 {
		enc := normalizeEncodingToken(vals[0])
		if enc == "" || enc == "identity" {
			return "", nil, false, nil
		}
		if !isSupportedEncoding(enc) {
			return "", nil, true, nil
		}
		return enc, nil, false, nil
	}

	var (
		tokens         [maxContentEncodingLayers]string
		canons         [maxContentEncodingLayers]string
		count          int
		hasUnsupported bool
	)
	for _, v := range vals {
		for part := range strings.SplitSeq(v, ",") {
			enc := normalizeEncodingToken(part)
			if enc == "" || enc == "identity" {
				continue
			}
			if count >= maxContentEncodingLayers {
				return "", nil, false, fmt.Errorf("%w: exceeds max %d layers", ErrTooManyContentEncodings, maxContentEncodingLayers)
			}
			if !isSupportedEncoding(enc) {
				hasUnsupported = true
				count++
				continue
			}
			canon := canonicalEncodingName(enc)
			if !hasUnsupported {
				for i := range count {
					if canons[i] == canon {
						return "", nil, false, fmt.Errorf("%w: duplicate encoding %q", ErrTooManyContentEncodings, enc)
					}
				}
			}
			tokens[count] = enc
			canons[count] = canon
			count++
		}
	}
	if hasUnsupported {
		return "", nil, true, nil
	}
	switch count {
	case 0:
		return "", nil, false, nil
	case 1:
		return tokens[0], nil, false, nil
	default:
		out := make([]string, count)
		copy(out, tokens[:count])
		return "", out, false, nil
	}
}
