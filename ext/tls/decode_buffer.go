package tls

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/internal/pool"
)

const (
	keepAliveDrainLimit   = 64 << 10 // 64 KiB
	tierSmallBuf          = pool.TierSmall
	tierMediumBuf         = pool.TierMedium
	maxReturnCap          = pool.DefaultMaxReturnCap
	directReadMaxPrealloc = 256 << 10 // Cap direct Content-Length pre-allocation
	maxConsecutiveEmpty   = 100
)

// readLimitedIntoBuffer reads at most limit bytes from r into buf without
// allocating an intermediate *io.LimitedReader.
func readLimitedIntoBuffer(buf *bytes.Buffer, r io.Reader, limit int64) error {
	var total int64
	emptyReads := 0
	for total < limit {
		if buf.Available() < 512 {
			buf.Grow(4096)
		}
		avail := buf.AvailableBuffer()
		dst := avail[:cap(avail)]
		if rem := limit - total; int64(len(dst)) > rem {
			dst = dst[:rem]
		}
		n, err := r.Read(dst)
		if n > 0 {
			_, _ = buf.Write(dst[:n])
			total += int64(n)
			emptyReads = 0
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if n == 0 {
			emptyReads++
			if emptyReads > maxConsecutiveEmpty {
				return io.ErrNoProgress
			}
		}
	}
	return nil
}

func computeBufferSizeHint(contentLength int64, maxBodyBytes int64, decoded bool) int {
	var est int64
	if decoded {
		est = tierMediumBuf
		if contentLength > 0 {
			if contentLength <= maxReturnCap/4 {
				est = contentLength * 4
			} else {
				est = maxReturnCap
			}
			if est < tierMediumBuf {
				est = tierMediumBuf
			}
		}
	} else if contentLength > 0 {
		est = contentLength
	} else {
		est = tierMediumBuf
	}
	if maxBodyBytes > 0 && est > maxBodyBytes {
		est = maxBodyBytes
	}
	if est > maxReturnCap {
		est = maxReturnCap
	}
	if est < 0 {
		est = tierSmallBuf
	}
	return int(est)
}

func buildBufferedResponse(
	req *anansi.Request,
	method string,
	targetIP string,
	rawResp *rawResponse,
	respHeaders http.Header,
	decodedReader io.Reader,
	single *singleLayerDecoder,
	closeDecoders func() error,
	decoded bool,
	maxBodyBytes int64,
	truncateOnMax bool,
	bufPool *pool.BufferPool,
	cancel context.CancelFunc,
) (*anansi.Response, error) {
	if bufPool == nil {
		bufPool = pool.Default
	}
	rawEOF := false
	cleanEOF := false
	shouldDrain := false
	// Buffered mode: always close decoders, drain up to 64 KiB ONLY when the
	// response succeeded cleanly and was not already at raw EOF. On errors,
	// BodyTooLargeError, decompression bombs, or truncated oversized bodies,
	// cancel reqCtx and close rawResp.body immediately without draining so
	// slow-drip tarpits cannot stall workers.
	defer func() {
		if single != nil {
			_ = single.Close()
			releaseSingleLayerDecoder(single)
		} else if closeDecoders != nil {
			_ = closeDecoders()
		}
		switch {
		case shouldDrain:
			_ = pool.DrainAndClose(rawResp.body, keepAliveDrainLimit)
		case cleanEOF:
			if rawResp.body != nil {
				_ = rawResp.body.Close()
			}
		default:
			if cancel != nil {
				cancel()
				cancel = nil
			}
			if rawResp.body != nil {
				_ = rawResp.body.Close()
			}
		}
		if rawResp.release != nil {
			rawResp.release()
		}
		if cancel != nil {
			cancel()
		}
	}()

	// Fast path: bodyless responses require no buffer pool interaction.
	if !decoded && hasNoResponseBody(method, rawResp.statusCode, rawResp.contentLength) {
		shouldDrain = true
		return &anansi.Response{
			Request:    req,
			StatusCode: rawResp.statusCode,
			URL:        rawResp.finalURL,
			Headers:    respHeaders,
			Body:       []byte{},
			Elapsed:    rawResp.elapsed,
			EgressIP:   rawResp.egressIP,
			TargetIP:   targetIP,
		}, nil
	}

	readLimit := int64(math.MaxInt64)
	if maxBodyBytes < math.MaxInt64 {
		readLimit = maxBodyBytes + 1
	}

	// Direct exact-size read fast path for uncompressed responses with known
	// Content-Length <= min(maxBodyBytes, directReadMaxPrealloc), avoiding both
	// BufferPool borrow/return and a second copy into resp.Body.
	var (
		directPrefix []byte
		directProbe  [1]byte
		directProbeN int
	)
	if !decoded && rawResp.contentLength > 0 &&
		rawResp.contentLength <= maxBodyBytes &&
		rawResp.contentLength <= directReadMaxPrealloc {
		cl := int(rawResp.contentLength)
		body := make([]byte, cl)
		off := 0
		emptyReads := 0
		for off < cl {
			n, rerr := decodedReader.Read(body[off:])
			off += n
			if n > 0 {
				emptyReads = 0
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					rawEOF = true
					body = body[:off]
					break
				}
				return nil, fmt.Errorf("anansi/tls: read response body: %w", rerr)
			}
			if n == 0 {
				emptyReads++
				if emptyReads > maxConsecutiveEmpty {
					return nil, fmt.Errorf("anansi/tls: read response body: %w", io.ErrNoProgress)
				}
			}
		}
		if !rawEOF {
			pn, perr := decodedReader.Read(directProbe[:])
			if pn == 0 && (perr == nil || errors.Is(perr, io.EOF)) {
				if errors.Is(perr, io.EOF) {
					rawEOF = true
				}
			} else if pn > 0 {
				directPrefix = body
				directProbeN = pn
			} else {
				return nil, fmt.Errorf("anansi/tls: read response body: %w", perr)
			}
		}
		if directPrefix == nil {
			if rawEOF {
				cleanEOF = true
			} else {
				shouldDrain = true
			}
			return &anansi.Response{
				Request:    req,
				StatusCode: rawResp.statusCode,
				URL:        rawResp.finalURL,
				Headers:    respHeaders,
				Body:       body,
				Elapsed:    rawResp.elapsed,
				EgressIP:   rawResp.egressIP,
				TargetIP:   targetIP,
			}, nil
		}
	}

	sizeHint := computeBufferSizeHint(rawResp.contentLength, maxBodyBytes, decoded)
	buf := bufPool.Get(sizeHint)
	defer bufPool.Put(buf)

	remainingLimit := readLimit
	if directPrefix != nil {
		_, _ = buf.Write(directPrefix)
		_, _ = buf.Write(directProbe[:directProbeN])
		already := int64(len(directPrefix) + directProbeN)
		if already >= remainingLimit {
			remainingLimit = 0
		} else {
			remainingLimit -= already
		}
	}

	// Enforce MaxBodyBytes AFTER decompression to defeat gzip/br/zstd bombs.
	if remainingLimit > 0 {
		if err := readLimitedIntoBuffer(buf, decodedReader, remainingLimit); err != nil {
			return nil, fmt.Errorf("anansi/tls: read response body: %w", err)
		}
	}

	exceeded := int64(buf.Len()) > maxBodyBytes
	if exceeded && !truncateOnMax {
		return nil, &anansi.BodyTooLargeError{
			Limit: maxBodyBytes,
			URL:   rawResp.finalURL,
		}
	}
	if !exceeded {
		if decoded {
			shouldDrain = true
		} else {
			rawEOF = true
			cleanEOF = true
		}
	}

	rawBytes := buf.Bytes()
	if exceeded {
		rawBytes = rawBytes[:maxBodyBytes]
	}

	body := make([]byte, len(rawBytes))
	copy(body, rawBytes)

	return &anansi.Response{
		Request:    req,
		StatusCode: rawResp.statusCode,
		URL:        rawResp.finalURL,
		Headers:    respHeaders,
		Body:       body,
		Elapsed:    rawResp.elapsed,
		EgressIP:   rawResp.egressIP,
		TargetIP:   targetIP,
	}, nil
}
