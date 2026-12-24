// Package selector provides Go-idiomatic HTML, XML, JSON, and Regex parsing
// with multi-level automatic charset decoding and relative-to-absolute link
// rewriting over *anansi.Response.
package selector

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/PuerkitoBio/goquery"
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/antchfx/htmlquery"
	"golang.org/x/net/html"
)

type options struct {
	encoding          string
	baseURL           string
	explicitBaseURL   bool
	makeAbsoluteLinks bool
	normalizeNBSP     bool
	stripControlChars bool
	maxDecodeBytes    int64
}

func defaultOptions() options {
	return options{
		stripControlChars: true,
		maxDecodeBytes:    DefaultMaxDecodeBytes,
	}
}

// Option configures Document decoding and parsing behavior.
type Option func(*options)

// WithEncoding forces a specific character encoding (e.g. "gbk", "gb18030",
// "big5", "shift_jis", "utf-8"), taking precedence over HTTP headers, HTML
// <meta> tags, and content sniffing.
func WithEncoding(encoding string) Option {
	return func(o *options) {
		o.encoding = strings.TrimSpace(encoding)
	}
}

// WithMakeAbsoluteLinks enables rewriting relative URLs in <a href>, <img src>,
// <link href>, and <script src> attributes to absolute URLs using the document's
// base URL during decoding.
func WithMakeAbsoluteLinks(enable bool) Option {
	return func(o *options) {
		o.makeAbsoluteLinks = enable
	}
}

// WithNormalizeNBSP replaces non-breaking space code points (\u00a0) with
// standard ASCII spaces (' ') in decoded text and HTML-decoded CSS/XPath text
// without mutating literal entities in JSON strings, <script> blocks, or attributes.
func WithNormalizeNBSP(enable bool) Option {
	return func(o *options) {
		o.normalizeNBSP = enable
	}
}

// WithStripControlChars toggles stripping NUL (\x00) and invalid XML/HTML C0
// control characters during decoding. Enabled by default.
func WithStripControlChars(enable bool) Option {
	return func(o *options) {
		o.stripControlChars = enable
	}
}

// WithMaxDecodeBytes sets the maximum number of decoded UTF-8 bytes produced
// from the response body. Defaults to DefaultMaxDecodeBytes (64 MiB).
func WithMaxDecodeBytes(limit int64) Option {
	return func(o *options) {
		if limit > 0 {
			o.maxDecodeBytes = limit
		}
	}
}

// WithBaseURL overrides the base URL used for relative link resolution,
// taking precedence over both the response URL and any HTML <base href> tag.
func WithBaseURL(baseURL string) Option {
	return func(o *options) {
		trimmed := strings.TrimSpace(baseURL)
		if trimmed != "" {
			o.baseURL = trimmed
			o.explicitBaseURL = true
		}
	}
}

type decodedDoc struct {
	raw        []byte
	utf8Bytes  []byte
	encoding   string
	baseURL    string
	parsedBase *url.URL
	baseOrigin string
}

// Document wraps a downloaded response and lazily decodes and parses it into
// UTF-8 text, goquery (CSS), and html.Node (XPath) trees at most once using
// embedded sync.Once guards. A Document is safe for concurrent read-only use
// across multiple goroutines.
type Document struct {
	raw         []byte
	stream      io.ReadCloser
	streamClose func() error
	baseURL     string
	parsed      *url.URL
	baseOrigin  string
	contentType string
	opts        options

	decodeOnce sync.Once
	decoded    decodedDoc
	decodeErr  error

	textOnce sync.Once
	text     string

	cssOnce sync.Once
	cssDoc  *goquery.Document
	cssErr  error

	xpathOnce sync.Once
	xpathRoot *html.Node
	xpathErr  error

	cachedDOM atomic.Pointer[html.Node]
}

// New creates a lazy-parsed Document from an *anansi.Response.
// When resp.Body is empty and resp.BodyStream is non-nil, the stream is read
// lazily at most once (bounded by WithMaxDecodeBytes) and closed via
// resp.Close() on first access.
// A nil response produces an empty, safe-to-use Document.
func New(resp *anansi.Response, opts ...Option) *Document {
	if resp == nil {
		return NewFromBytes(nil, "", nil, opts...)
	}
	baseURL := strings.TrimSpace(resp.URL)
	if baseURL == "" && resp.Request != nil {
		baseURL = strings.TrimSpace(resp.Request.URL)
	}
	var stream io.ReadCloser
	var streamClose func() error
	if len(resp.Body) == 0 && resp.BodyStream != nil {
		stream = resp.BodyStream
		streamClose = resp.Close
	}
	return newDocument(resp.Body, stream, streamClose, baseURL, resp.Headers, opts...)
}

// NewFromBytes creates a lazy-parsed Document directly from raw bytes, base URL,
// and optional HTTP response headers.
func NewFromBytes(body []byte, baseURL string, headers http.Header, opts ...Option) *Document {
	return newDocument(body, nil, nil, baseURL, headers, opts...)
}

func newDocument(body []byte, stream io.ReadCloser, streamClose func() error, baseURL string, headers http.Header, opts ...Option) *Document {
	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	resolvedBase := strings.TrimSpace(baseURL)
	if cfg.baseURL != "" {
		resolvedBase = cfg.baseURL
	}

	var parsedBase *url.URL
	var baseOrigin string
	if resolvedBase != "" {
		if u, err := url.Parse(resolvedBase); err == nil && u.IsAbs() {
			parsedBase = u
			baseOrigin = computeBaseOrigin(u)
		}
	}

	return &Document{
		raw:         body,
		stream:      stream,
		streamClose: streamClose,
		baseURL:     resolvedBase,
		parsed:      parsedBase,
		baseOrigin:  baseOrigin,
		contentType: headerContentType(headers),
		opts:        cfg,
	}
}

func (d *Document) decode() (decodedDoc, error) {
	d.decodeOnce.Do(func() {
		raw := d.raw
		if len(raw) == 0 && d.stream != nil {
			maxBytes := d.opts.maxDecodeBytes
			if maxBytes <= 0 {
				maxBytes = DefaultMaxDecodeBytes
			}
			data, readErr := readBounded(d.stream, maxBytes)
			var closeErr error
			if d.streamClose != nil {
				closeErr = d.streamClose()
			} else {
				closeErr = d.stream.Close()
			}
			if readErr != nil {
				d.decoded = decodedDoc{encoding: "utf-8", baseURL: d.baseURL, parsedBase: d.parsed, baseOrigin: d.baseOrigin}
				d.decodeErr = readErr
				return
			}
			if closeErr != nil {
				d.decoded = decodedDoc{raw: data, encoding: "utf-8", baseURL: d.baseURL, parsedBase: d.parsed, baseOrigin: d.baseOrigin}
				d.decodeErr = closeErr
				return
			}
			raw = data
		}

		utf8Bytes, enc, err := decodeBytes(raw, d.contentType, decodeConfig{
			explicitEncoding:  d.opts.encoding,
			stripControlChars: d.opts.stripControlChars,
			normalizeNBSP:     d.opts.normalizeNBSP,
			maxDecodeBytes:    d.opts.maxDecodeBytes,
		})
		if err != nil {
			d.decoded = decodedDoc{raw: raw, encoding: enc, baseURL: d.baseURL, parsedBase: d.parsed, baseOrigin: d.baseOrigin}
			d.decodeErr = err
			return
		}
		effectiveBase := d.baseURL
		effectiveParsed := d.parsed
		effectiveOrigin := d.baseOrigin
		if !d.opts.explicitBaseURL {
			if resolved := resolveDocumentBaseURLBytes(utf8Bytes, d.parsed); resolved != nil {
				if resolved != d.parsed {
					effectiveParsed = resolved
					effectiveBase = resolved.String()
					effectiveOrigin = computeBaseOrigin(resolved)
				}
			}
		}
		if d.opts.makeAbsoluteLinks && effectiveParsed != nil {
			maxBytes := d.opts.maxDecodeBytes
			if maxBytes <= 0 {
				maxBytes = DefaultMaxDecodeBytes
			}
			utf8Bytes = makeAbsoluteLinksWithBaseBytes(utf8Bytes, effectiveParsed, maxBytes)
		}
		d.decoded = decodedDoc{
			raw:        raw,
			utf8Bytes:  utf8Bytes,
			encoding:   enc,
			baseURL:    effectiveBase,
			parsedBase: effectiveParsed,
			baseOrigin: effectiveOrigin,
		}
	})
	return d.decoded, d.decodeErr
}

func (d *Document) cssDocument() (*goquery.Document, error) {
	d.cssOnce.Do(func() {
		if root := d.cachedDOM.Load(); root != nil {
			d.cssDoc = goquery.NewDocumentFromNode(root)
			return
		}
		dec, err := d.decode()
		if err != nil {
			d.cssErr = err
			return
		}
		d.cssDoc, d.cssErr = goquery.NewDocumentFromReader(bytes.NewReader(dec.utf8Bytes))
		if d.cssErr == nil && d.cssDoc != nil && len(d.cssDoc.Nodes) > 0 {
			d.cachedDOM.CompareAndSwap(nil, d.cssDoc.Nodes[0])
		}
	})
	return d.cssDoc, d.cssErr
}

func (d *Document) xpathDocument() (*html.Node, error) {
	d.xpathOnce.Do(func() {
		if root := d.cachedDOM.Load(); root != nil {
			d.xpathRoot = root
			return
		}
		dec, err := d.decode()
		if err != nil {
			d.xpathErr = err
			return
		}
		d.xpathRoot, d.xpathErr = htmlquery.Parse(bytes.NewReader(dec.utf8Bytes))
		if d.xpathErr == nil && d.xpathRoot != nil {
			d.cachedDOM.CompareAndSwap(nil, d.xpathRoot)
		}
	})
	return d.xpathRoot, d.xpathErr
}

// domRoot returns the lazily parsed HTML DOM root, reusing an already-parsed
// tree from CSS/XPath/Markdown/Structured calls without re-parsing.
func (d *Document) domRoot() (*html.Node, error) {
	if root := d.cachedDOM.Load(); root != nil {
		return root, nil
	}
	return d.xpathDocument()
}

// Text returns the decoded UTF-8 text of the document (with optional absolute
// link rewriting and NBSP normalization applied).
func (d *Document) Text() string {
	if d == nil {
		return ""
	}
	d.textOnce.Do(func() {
		dec, _ := d.decode()
		if len(dec.utf8Bytes) > 0 {
			d.text = string(dec.utf8Bytes)
		}
	})
	return d.text
}

// Encoding returns the canonical lowercase character encoding detected or
// applied when decoding the document (e.g. "utf-8", "gbk", "gb18030", "big5",
// "shift_jis", "windows-1252").
func (d *Document) Encoding() string {
	if d == nil {
		return ""
	}
	dec, _ := d.decode()
	return dec.encoding
}

// Bytes returns the decoded UTF-8 content as a byte slice.
// Returns nil if the decoded content is empty. Use RawBytes for the original
// undecoded response body bytes.
func (d *Document) Bytes() []byte {
	if d == nil {
		return nil
	}
	dec, _ := d.decode()
	if len(dec.utf8Bytes) == 0 {
		return nil
	}
	out := make([]byte, len(dec.utf8Bytes))
	copy(out, dec.utf8Bytes)
	return out
}

// RawBytes returns the original undecoded response bytes passed to the Document.
func (d *Document) RawBytes() []byte {
	if d == nil {
		return nil
	}
	if len(d.raw) > 0 || d.stream == nil {
		return d.raw
	}
	dec, _ := d.decode()
	return dec.raw
}

// BaseURL returns the effective base URL used for relative link resolution,
// honoring the document's first valid <base href> unless overridden via WithBaseURL.
func (d *Document) BaseURL() string {
	if d == nil {
		return ""
	}
	if d.opts.explicitBaseURL {
		return d.baseURL
	}
	dec, _ := d.decode()
	if dec.baseURL != "" {
		return dec.baseURL
	}
	return d.baseURL
}

// DecodeErr returns any error encountered during charset decoding.
func (d *Document) DecodeErr() error {
	if d == nil {
		return nil
	}
	_, err := d.decode()
	return err
}
