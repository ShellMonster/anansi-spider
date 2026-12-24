package anansi

import (
	"bufio"
	"compress/gzip"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMaxSitemapBytes int64 = 50 << 20 // 50 MiB bounded decompression/read cap
	gzipRawSlackBytes      int64 = 64 << 10 // 64 KiB framing slack for compressed stream cap
)

// SitemapEntry represents a single <url> or <sitemap> entry streamed from an
// XML sitemap or sitemap index document.
type SitemapEntry struct {
	Loc        string
	LastMod    time.Time
	ChangeFreq string
	Priority   float64
	IsIndex    bool
}

type sitemapConfig struct {
	maxEntries int
	maxBytes   int64
	gzipSet    bool
	gzip       bool
}

// SitemapOption configures ParseSitemap streaming limits and decompression.
type SitemapOption func(*sitemapConfig)

// WithSitemapMaxEntries caps the maximum number of entries yielded by
// ParseSitemap. Values <= 0 allow unlimited entries.
func WithSitemapMaxEntries(n int) SitemapOption {
	return func(c *sitemapConfig) {
		if n <= 0 {
			c.maxEntries = 0
			return
		}
		c.maxEntries = n
	}
}

// WithSitemapMaxBytes sets the maximum number of decompressed (or raw XML)
// bytes ParseSitemap will read before aborting with *BodyTooLargeError.
// Defaults to 50 MiB to bound gzip zip-bomb amplification. Values <= 0 reset
// to the default 50 MiB cap.
func WithSitemapMaxBytes(limit int64) SitemapOption {
	return func(c *sitemapConfig) {
		if limit <= 0 {
			c.maxBytes = defaultMaxSitemapBytes
			return
		}
		if limit > math.MaxInt64-1 {
			limit = math.MaxInt64 - 1
		}
		c.maxBytes = limit
	}
}

// WithSitemapGzip explicitly enables or disables gzip decompression. When
// omitted, ParseSitemap automatically detects the \x1f\x8b gzip magic header.
func WithSitemapGzip(enabled bool) SitemapOption {
	return func(c *sitemapConfig) {
		c.gzipSet = true
		c.gzip = enabled
	}
}

type xmlSitemapURL struct {
	Loc        string `xml:"loc"`
	LastMod    string `xml:"lastmod"`
	ChangeFreq string `xml:"changefreq"`
	Priority   string `xml:"priority"`
}

type xmlSitemapRef struct {
	Loc     string `xml:"loc"`
	LastMod string `xml:"lastmod"`
}

// ParseSitemap streams <urlset><url> and <sitemapindex><sitemap> entries from r
// in O(1) memory using Go's stdlib encoding/xml.Decoder and compress/gzip.
//
// Gzipped sitemaps (.xml.gz) are auto-detected by the \x1f\x8b magic header
// unless overridden with WithSitemapGzip. Both raw and decompressed reads are
// strictly bounded by WithSitemapMaxBytes (default 50 MiB), returning
// *BodyTooLargeError if exceeded. Works cleanly with both Spider.Seed and
// Response.BodyStream.
func ParseSitemap(r io.Reader, opts ...SitemapOption) iter.Seq2[SitemapEntry, error] {
	cfg := sitemapConfig{
		maxBytes: defaultMaxSitemapBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(yield func(SitemapEntry, error) bool) {
		if r == nil {
			yield(SitemapEntry{}, errors.New("anansi: sitemap reader must not be nil"))
			return
		}

		maxBytes := cfg.maxBytes
		if maxBytes <= 0 {
			maxBytes = defaultMaxSitemapBytes
		}
		if maxBytes > math.MaxInt64-1 {
			maxBytes = math.MaxInt64 - 1
		}

		// Bound raw input as well so a malformed gzip header cannot consume
		// unbounded bytes prior to decompression.
		rawCap := maxBytes
		if rawCap < math.MaxInt64-gzipRawSlackBytes {
			rawCap += gzipRawSlackBytes
		} else {
			rawCap = math.MaxInt64 - 1
		}
		rawLR := &io.LimitedReader{R: r, N: rawCap + 1}
		br := bufio.NewReader(rawLR)

		useGzip := cfg.gzip
		if !cfg.gzipSet {
			hdr, err := br.Peek(2)
			if err == nil && len(hdr) == 2 && hdr[0] == 0x1f && hdr[1] == 0x8b {
				useGzip = true
			}
		}

		var xmlSrc io.Reader
		if useGzip {
			gz, err := gzip.NewReader(br)
			if err != nil {
				if rawLR.N <= 0 {
					yield(SitemapEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				yield(SitemapEntry{}, fmt.Errorf("anansi: open gzip sitemap: %w", err))
				return
			}
			defer func() { _ = gz.Close() }()
			xmlSrc = gz
		} else {
			xmlSrc = br
		}

		lr := &io.LimitedReader{R: xmlSrc, N: maxBytes + 1}
		xmlBR := bufio.NewReader(lr)
		skipUTF8BOM(xmlBR)

		dec := xml.NewDecoder(xmlBR)
		dec.Entity = xml.HTMLEntity

		const (
			modeNone = iota
			modeURLSet
			modeSitemapIndex
		)
		mode := modeNone
		count := 0

		for {
			tok, err := dec.Token()
			if err != nil {
				if lr.N <= 0 || rawLR.N <= 0 {
					yield(SitemapEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				if errors.Is(err, io.EOF) {
					return
				}
				yield(SitemapEntry{}, fmt.Errorf("anansi: parse sitemap: %w", err))
				return
			}

			se, ok := tok.(xml.StartElement)
			if !ok {
				continue
			}

			local := strings.ToLower(se.Name.Local)
			if mode == modeNone {
				switch local {
				case "urlset":
					mode = modeURLSet
				case "sitemapindex":
					mode = modeSitemapIndex
				}
				continue
			}

			switch {
			case mode == modeURLSet && local == "url":
				var raw xmlSitemapURL
				if err := dec.DecodeElement(&raw, &se); err != nil {
					if lr.N <= 0 || rawLR.N <= 0 {
						yield(SitemapEntry{}, &BodyTooLargeError{Limit: maxBytes})
						return
					}
					yield(SitemapEntry{}, fmt.Errorf("anansi: decode sitemap url: %w", err))
					return
				}
				if lr.N <= 0 || rawLR.N <= 0 {
					yield(SitemapEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				loc := strings.TrimSpace(raw.Loc)
				if loc == "" {
					continue
				}
				entry := SitemapEntry{
					Loc:        loc,
					LastMod:    parseSitemapTime(raw.LastMod),
					ChangeFreq: strings.TrimSpace(raw.ChangeFreq),
					Priority:   parseSitemapPriority(raw.Priority),
					IsIndex:    false,
				}
				count++
				if !yield(entry, nil) {
					return
				}
				if cfg.maxEntries > 0 && count >= cfg.maxEntries {
					return
				}

			case mode == modeSitemapIndex && local == "sitemap":
				var raw xmlSitemapRef
				if err := dec.DecodeElement(&raw, &se); err != nil {
					if lr.N <= 0 || rawLR.N <= 0 {
						yield(SitemapEntry{}, &BodyTooLargeError{Limit: maxBytes})
						return
					}
					yield(SitemapEntry{}, fmt.Errorf("anansi: decode sitemap index entry: %w", err))
					return
				}
				if lr.N <= 0 || rawLR.N <= 0 {
					yield(SitemapEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				loc := strings.TrimSpace(raw.Loc)
				if loc == "" {
					continue
				}
				entry := SitemapEntry{
					Loc:     loc,
					LastMod: parseSitemapTime(raw.LastMod),
					IsIndex: true,
				}
				count++
				if !yield(entry, nil) {
					return
				}
				if cfg.maxEntries > 0 && count >= cfg.maxEntries {
					return
				}
			}
		}
	}
}

// SitemapRequests streams entries from ParseSitemap(r), validates each Loc as
// an HTTP(S) URL via ValidateHTTPURL, and yields *Request values configured
// with reqOpts. Suitable directly as a Spider.Seed return value.
func SitemapRequests(r io.Reader, reqOpts ...RequestOption) iter.Seq2[*Request, error] {
	optsCopy := append([]RequestOption(nil), reqOpts...)
	return func(yield func(*Request, error) bool) {
		for entry, err := range ParseSitemap(r) {
			if err != nil {
				yield(nil, err)
				return
			}
			if _, valErr := ValidateHTTPURL(entry.Loc); valErr != nil {
				if !yield(nil, fmt.Errorf("anansi: sitemap entry URL: %w", valErr)) {
					return
				}
				continue
			}
			if !yield(NewRequest(entry.Loc, optsCopy...), nil) {
				return
			}
		}
	}
}

func skipUTF8BOM(br *bufio.Reader) {
	if br == nil {
		return
	}
	bom, err := br.Peek(3)
	if err == nil && len(bom) == 3 && bom[0] == 0xef && bom[1] == 0xbb && bom[2] == 0xbf {
		_, _ = br.Discard(3)
	}
}

func parseSitemapPriority(raw string) float64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

var sitemapTimeLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02T15:04:05-07:00",
	"2006-01-02T15:04-07:00",
	"2006-01-02T15:04:05Z",
	"2006-01-02T15:04Z",
	"2006-01-02 15:04:05",
	"2006-01-02",
	"2006-01",
	"2006",
}

func parseSitemapTime(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	for _, layout := range sitemapTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return time.Time{}
}
