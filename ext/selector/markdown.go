package selector

import (
	"net/url"
	"strings"

	"golang.org/x/net/html"
)

const (
	// DefaultMarkdownMaxBytes is the default output size cap for Document.Markdown (1 MiB).
	DefaultMarkdownMaxBytes = 1 << 20
	maxMarkdownHardCap      = 16 << 20
	maxMarkdownDOMDepth     = 256
	maxMarkdownListDepth    = 16
	maxMarkdownQuoteDepth   = 16
)

type markdownOptions struct {
	maxBytes        int
	baseURL         string
	hasBaseURL      bool
	includeLinks    bool
	includeImages   bool
	mainContentOnly bool
	skipSelectors   []string
}

func defaultMarkdownOptions() markdownOptions {
	return markdownOptions{
		maxBytes:      DefaultMarkdownMaxBytes,
		includeLinks:  true,
		includeImages: true,
	}
}

// MarkdownOption configures Document.Markdown conversion behavior.
type MarkdownOption func(*markdownOptions)

// WithMarkdownMaxBytes caps the Markdown output length in bytes. Defaults to
// DefaultMarkdownMaxBytes (1 MiB) and is hard-capped at 16 MiB. Output is
// always truncated cleanly on UTF-8 rune boundaries.
func WithMarkdownMaxBytes(n int) MarkdownOption {
	return func(o *markdownOptions) {
		if n > 0 {
			o.maxBytes = min(n, maxMarkdownHardCap)
		}
	}
}

// WithMarkdownBaseURL overrides the base URL used to resolve relative link and
// image URLs in Markdown output. Unsafe schemes (javascript:, vbscript:, data:)
// are always rejected regardless of base URL.
func WithMarkdownBaseURL(base string) MarkdownOption {
	return func(o *markdownOptions) {
		trimmed := strings.TrimSpace(base)
		if trimmed != "" {
			o.baseURL = trimmed
			o.hasBaseURL = true
		}
	}
}

// WithMarkdownIncludeLinks toggles Markdown link formatting ([text](url)).
// When false, anchor inner text is emitted without link targets. Defaults to true.
func WithMarkdownIncludeLinks(enable bool) MarkdownOption {
	return func(o *markdownOptions) {
		o.includeLinks = enable
	}
}

// WithMarkdownIncludeImages toggles Markdown image rendering (![alt](src)).
// Defaults to true (falling back to alt text if src is missing or unsafe).
// When false, image elements are omitted.
func WithMarkdownIncludeImages(enable bool) MarkdownOption {
	return func(o *markdownOptions) {
		o.includeImages = enable
	}
}

// WithMarkdownSkipSelectors skips matching HTML elements during Markdown
// conversion. Supports tag names ("aside", "form"), class selectors (".ads"),
// ID selectors ("#banner"), and simple tag+class/ID forms ("div.promo", "div#nav").
func WithMarkdownSkipSelectors(selectors ...string) MarkdownOption {
	return func(o *markdownOptions) {
		o.skipSelectors = append(o.skipSelectors, selectors...)
	}
}

// WithMarkdownKeepChrome controls whether page chrome elements (<nav>, <footer>,
// <aside>) are retained (true, default) or dropped (false, equivalent to
// WithMarkdownMainContentOnly(true)).
func WithMarkdownKeepChrome(enable bool) MarkdownOption {
	return func(o *markdownOptions) {
		o.mainContentOnly = !enable
	}
}

// WithMarkdownMainContentOnly drops page chrome elements (<nav>, <footer>,
// <aside>) in addition to default non-content tags (<script>, <style>,
// <noscript>, <template>, <svg>, <iframe>).
func WithMarkdownMainContentOnly(enable bool) MarkdownOption {
	return func(o *markdownOptions) {
		o.mainContentOnly = enable
	}
}

// Markdown converts the Document's HTML DOM tree to clean, byte-bounded GFM
// Markdown without re-parsing when the HTML tree is already cached.
//
// By default it drops <script>, <style>, <noscript>, <template>, <svg>, and
// <iframe>, resolves relative links/images against the effective base URL while
// stripping unsafe schemes (javascript:, vbscript:, data:), enforces depth and
// size bounds against adversarial HTML, and truncates cleanly on UTF-8 rune
// boundaries.
func (d *Document) Markdown(opts ...MarkdownOption) string {
	if d == nil {
		return ""
	}
	root, err := d.domRoot()
	if err != nil || root == nil {
		return ""
	}

	cfg := defaultMarkdownOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var base *url.URL
	var baseOrigin string
	if cfg.hasBaseURL {
		if u, err := url.Parse(cfg.baseURL); err == nil && u.IsAbs() {
			base = u
			baseOrigin = computeBaseOrigin(u)
		}
	} else {
		dec, _ := d.decode()
		base = dec.parsedBase
		baseOrigin = dec.baseOrigin
		if base == nil {
			base = d.parsed
			baseOrigin = d.baseOrigin
		}
	}

	target := findBodyNode(root)
	if target == nil {
		target = root
	}

	r := &mdRenderer{
		cfg:           cfg,
		base:          base,
		baseOrigin:    baseOrigin,
		normalizeNBSP: d.opts.normalizeNBSP,
		skip:          compileSkipMatcher(cfg.skipSelectors),
	}

	initCap := min(cfg.maxBytes, 4096)
	w := newMDWriter(cfg.maxBytes, initCap)
	r.renderChildren(target, &w, 0, 0, 0, false)
	return w.finish()
}

type mdRenderer struct {
	cfg           markdownOptions
	base          *url.URL
	baseOrigin    string
	normalizeNBSP bool
	skip          mdSkipMatcher
	inTable       bool
}

func (r *mdRenderer) shouldSkip(n *html.Node) bool {
	if n.Namespace != "" {
		return true
	}
	switch n.Data {
	case "script", "style", "noscript", "template", "svg", "iframe", "head":
		return true
	case "nav", "footer", "aside":
		if r.cfg.mainContentOnly {
			return true
		}
	}
	return r.skip.matches(n)
}

func (r *mdRenderer) renderChildren(parent *html.Node, w *mdWriter, depth, listDepth, quoteDepth int, inLink bool) {
	if depth >= maxMarkdownDOMDepth || w.truncated {
		return
	}
	for c := parent.FirstChild; c != nil && !w.truncated; c = c.NextSibling {
		r.renderNode(c, w, depth+1, listDepth, quoteDepth, inLink)
	}
}

func (r *mdRenderer) renderNode(n *html.Node, w *mdWriter, depth, listDepth, quoteDepth int, inLink bool) {
	if n == nil || depth >= maxMarkdownDOMDepth || w.truncated {
		return
	}
	switch n.Type {
	case html.TextNode:
		w.writeText(n.Data, r.normalizeNBSP, inLink)
		return
	case html.DocumentNode:
		r.renderChildren(n, w, depth, listDepth, quoteDepth, inLink)
		return
	case html.ElementNode:
		if r.shouldSkip(n) {
			return
		}
	default:
		return
	}

	switch n.Data {
	case "h1", "h2", "h3", "h4", "h5", "h6":
		r.renderHeading(n, w, int(n.Data[1]-'0'), depth, quoteDepth)
	case "p":
		w.ensureNewlines(2)
		r.renderChildren(n, w, depth, listDepth, quoteDepth, inLink)
		w.ensureNewlines(2)
	case "br":
		w.writeLineBreak()
	case "hr":
		w.ensureNewlines(2)
		w.writeRawBlock("---")
		w.ensureNewlines(2)
	case "em", "i":
		r.renderInlineWrap(n, w, "*", depth, listDepth, quoteDepth, inLink)
	case "strong", "b":
		r.renderInlineWrap(n, w, "**", depth, listDepth, quoteDepth, inLink)
	case "del", "s":
		r.renderInlineWrap(n, w, "~~", depth, listDepth, quoteDepth, inLink)
	case "code":
		r.renderInlineCode(n, w)
	case "pre":
		r.renderPre(n, w)
	case "a":
		r.renderLink(n, w, depth, listDepth, quoteDepth)
	case "img":
		r.renderImage(n, w)
	case "ul":
		r.renderList(n, w, false, depth, listDepth, quoteDepth, inLink)
	case "ol":
		r.renderList(n, w, true, depth, listDepth, quoteDepth, inLink)
	case "blockquote":
		r.renderBlockquote(n, w, depth, listDepth, quoteDepth, inLink)
	case "table":
		r.renderTable(n, w, depth, quoteDepth)
	case "div", "section", "article", "main", "header", "footer", "nav", "aside",
		"figure", "figcaption", "address", "details", "summary", "dl", "dt", "dd":
		w.ensureNewlines(2)
		r.renderChildren(n, w, depth, listDepth, quoteDepth, inLink)
		w.ensureNewlines(2)
	default:
		r.renderChildren(n, w, depth, listDepth, quoteDepth, inLink)
	}
}

func findBodyNode(root *html.Node) *html.Node {
	stack := make([]*html.Node, 1, 16)
	stack[0] = root
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n.Type == html.ElementNode && n.Namespace == "" {
			if n.Data == "body" {
				return n
			}
			if n.Data == "head" || n.Data == "template" {
				continue
			}
		}
		for c := n.LastChild; c != nil; c = c.PrevSibling {
			stack = append(stack, c)
		}
	}
	return nil
}

// resolveSafeURLBounded validates and resolves rawVal while bounding input and
// resolved length against maxBytes so oversized href/src attributes never
// allocate multi-MiB intermediates when remaining output budget is small.
func resolveSafeURLBounded(rawVal string, base *url.URL, baseOrigin string, maxBytes int) (string, bool, bool) {
	if maxBytes <= 0 {
		return "", false, false
	}
	trimmed := strings.TrimSpace(rawVal)
	if trimmed == "" || isUnsafeURLScheme(trimmed) {
		return "", false, false
	}
	clipped := false
	if inputCap := maxBytes + 4; len(trimmed) > inputCap {
		trimmed = trimUTF8String(trimmed, inputCap)
		if n := len(trimmed); n >= 1 && trimmed[n-1] == '%' {
			trimmed = trimmed[:n-1]
		} else if n >= 2 && trimmed[n-2] == '%' {
			trimmed = trimmed[:n-2]
		}
		clipped = true
	}
	resolved, ok := resolveSafeURL(trimmed, base, baseOrigin)
	if !ok {
		return "", false, false
	}
	if len(resolved) > maxBytes {
		resolved = trimUTF8String(resolved, maxBytes)
		clipped = true
	}
	return resolved, clipped, true
}

type mdSkipRule struct {
	tag   string
	class string
	id    string
}

type mdSkipMatcher struct {
	tags  map[string]struct{}
	rules []mdSkipRule
}

func compileSkipMatcher(selectors []string) mdSkipMatcher {
	var m mdSkipMatcher
	for _, raw := range selectors {
		sel := strings.TrimSpace(raw)
		if sel == "" {
			continue
		}
		if dot := strings.IndexByte(sel, '.'); dot >= 0 {
			m.rules = append(m.rules, mdSkipRule{
				tag:   strings.ToLower(sel[:dot]),
				class: sel[dot+1:],
			})
			continue
		}
		if hash := strings.IndexByte(sel, '#'); hash >= 0 {
			m.rules = append(m.rules, mdSkipRule{
				tag: strings.ToLower(sel[:hash]),
				id:  sel[hash+1:],
			})
			continue
		}
		if m.tags == nil {
			m.tags = make(map[string]struct{}, len(selectors))
		}
		m.tags[strings.ToLower(sel)] = struct{}{}
	}
	return m
}

func (m mdSkipMatcher) matches(n *html.Node) bool {
	if len(m.tags) > 0 {
		if _, ok := m.tags[n.Data]; ok {
			return true
		}
	}
	for _, rule := range m.rules {
		if rule.tag != "" && n.Data != rule.tag {
			continue
		}
		if rule.id != "" {
			if id, ok := nodeAttr(n, "id"); !ok || id != rule.id {
				continue
			}
			return true
		}
		if rule.class != "" {
			cls, ok := nodeAttr(n, "class")
			if !ok {
				continue
			}
			for tok := range strings.FieldsSeq(cls) {
				if tok == rule.class {
					return true
				}
			}
		}
	}
	return false
}
