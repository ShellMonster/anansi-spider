package selector

import (
	"strconv"
	"strings"

	"golang.org/x/net/html"
)

func (r *mdRenderer) renderHeading(n *html.Node, w *mdWriter, level, depth, quoteDepth int) {
	sub := newMDWriter(w.remaining(), 128)
	r.renderChildren(n, &sub, depth, 0, quoteDepth, false)
	text := collapseSingleLine(sub.finish())
	if text == "" {
		return
	}
	w.ensureNewlines(2)
	w.writeRawBlock(strings.Repeat("#", level) + " " + text)
	w.ensureNewlines(2)
}

func (r *mdRenderer) renderInlineWrap(n *html.Node, w *mdWriter, delim string, depth, listDepth, quoteDepth int, inLink bool) {
	leadSpace, trailSpace := nodeBoundarySpaces(n)
	if leadSpace {
		w.markSpace()
	}
	sub := newMDWriter(w.remaining(), 128)
	r.renderChildren(n, &sub, depth, listDepth, quoteDepth, inLink)
	inner := strings.TrimSpace(sub.finish())
	if inner != "" {
		w.writeInlineToken(delim + inner + delim)
	}
	if trailSpace {
		w.markSpace()
	}
}

func (r *mdRenderer) renderInlineCode(n *html.Node, w *mdWriter) {
	raw, clipped := collectNodeTextFiltered(n, w.remaining(), r.shouldSkip)
	if r.normalizeNBSP {
		raw = strings.ReplaceAll(raw, "\u00a0", " ")
	}
	code := collapseNewlinesToSpace(raw)
	if code == "" {
		if clipped {
			w.truncated = true
		}
		return
	}
	if clipped {
		fence := strings.Repeat("`", longestBacktickRun(code)+1)
		if strings.HasPrefix(code, "`") {
			w.writeInlineToken(fence + " " + code)
		} else {
			w.writeInlineToken(fence + code)
		}
		w.truncated = true
		return
	}
	w.writeInlineToken(formatInlineCode(code))
}

func (r *mdRenderer) renderPre(n *html.Node, w *mdWriter) {
	lang := extractCodeLanguage(n)
	codeNode := n
	if childCode := findDirectChild(n, "code"); childCode != nil && !r.shouldSkip(childCode) {
		if childLang := extractCodeLanguage(childCode); childLang != "" {
			lang = childLang
		}
		codeNode = childCode
	}
	raw, clipped := collectNodeTextFiltered(codeNode, w.remaining(), r.shouldSkip)
	if r.normalizeNBSP {
		raw = strings.ReplaceAll(raw, "\u00a0", " ")
	}
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.ReplaceAll(raw, "\r", "\n")
	raw = strings.TrimPrefix(raw, "\n")
	raw = strings.TrimRight(raw, "\n")
	if strings.TrimSpace(raw) == "" {
		if clipped {
			w.truncated = true
		}
		return
	}

	fenceLen := max(3, longestBacktickRun(raw)+1)
	fence := strings.Repeat("`", fenceLen)

	w.ensureNewlines(2)
	if clipped {
		w.writeRawBlock(fence + lang + "\n" + raw)
		w.truncated = true
		return
	}
	w.writeRawBlock(fence + lang + "\n" + raw + "\n" + fence)
	w.ensureNewlines(2)
}

func (r *mdRenderer) renderLink(n *html.Node, w *mdWriter, depth, listDepth, quoteDepth int) {
	if w.truncated {
		return
	}
	rem := w.remaining()
	if rem <= 0 {
		w.truncated = true
		return
	}
	leadSpace, trailSpace := nodeBoundarySpaces(n)
	if leadSpace {
		w.markSpace()
	}

	href, hasHref := nodeAttr(n, "href")
	resolved := ""
	hrefClipped := false
	if r.cfg.includeLinks && hasHref {
		if u, clipped, ok := resolveSafeURLBounded(href, r.base, r.baseOrigin, rem); ok {
			resolved = u
			hrefClipped = clipped
		}
	}

	if resolved == "" {
		r.renderChildren(n, w, depth, listDepth, quoteDepth, false)
		if trailSpace {
			w.markSpace()
		}
		return
	}

	sub := newMDWriter(w.remaining(), 128)
	r.renderChildren(n, &sub, depth, listDepth, quoteDepth, true)
	label := collapseSingleLine(sub.finish())
	if label != "" {
		w.flushPending()
		w.writeRaw("[")
		w.writeRaw(label)
		if sub.truncated {
			w.truncated = true
		}
		w.writeRaw("](")
		w.writeBoundedEscaped(resolved, hrefClipped, escapeMarkdownLinkDest)
		w.writeRaw(")")
	} else if sub.truncated {
		w.truncated = true
	}
	if trailSpace {
		w.markSpace()
	}
}

func (r *mdRenderer) renderImage(n *html.Node, w *mdWriter) {
	if !r.cfg.includeImages || w.truncated {
		return
	}
	rem := w.remaining()
	if rem <= 0 {
		w.truncated = true
		return
	}
	altRaw, _ := nodeAttr(n, "alt")
	alt, altClipped := collapseBoundedText(altRaw, rem, r.normalizeNBSP)

	srcRaw, _ := nodeAttr(n, "src")
	if resolved, srcClipped, ok := resolveSafeURLBounded(srcRaw, r.base, r.baseOrigin, rem); ok {
		w.flushPending()
		w.writeRaw("![")
		if alt != "" || altClipped {
			w.writeBoundedEscaped(alt, altClipped, escapeMarkdownBrackets)
		}
		w.writeRaw("](")
		w.writeBoundedEscaped(resolved, srcClipped, escapeMarkdownLinkDest)
		w.writeRaw(")")
		return
	}
	if alt != "" || altClipped {
		w.flushPending()
		w.writeRaw(alt)
		if altClipped {
			w.truncated = true
		}
	}
}

func (r *mdRenderer) renderList(n *html.Node, w *mdWriter, ordered bool, depth, listDepth, quoteDepth int, inLink bool) {
	nextDepth := listDepth + 1
	indentLevel := min(nextDepth, maxMarkdownListDepth) - 1
	indent := strings.Repeat("  ", indentLevel)

	if listDepth == 0 {
		w.ensureNewlines(2)
	} else {
		w.ensureNewlines(1)
	}

	counter := 1
	if ordered {
		if startAttr, ok := nodeAttr(n, "start"); ok {
			if parsed, err := strconv.Atoi(strings.TrimSpace(startAttr)); err == nil && parsed > 0 {
				counter = parsed
			}
		}
	}

	for c := n.FirstChild; c != nil && !w.truncated; c = c.NextSibling {
		if c.Type != html.ElementNode || c.Namespace != "" || c.Data != "li" {
			continue
		}
		if r.shouldSkip(c) {
			continue
		}
		prefix := indent + "- "
		if ordered {
			prefix = indent + strconv.Itoa(counter) + ". "
			counter++
		}
		r.renderListItem(c, w, prefix, depth+1, nextDepth, quoteDepth, inLink)
	}

	if listDepth == 0 {
		w.ensureNewlines(2)
	}
}

func (r *mdRenderer) renderListItem(li *html.Node, w *mdWriter, prefix string, depth, listDepth, quoteDepth int, inLink bool) {
	if depth >= maxMarkdownDOMDepth || w.truncated {
		return
	}
	sub := newMDWriter(w.remaining(), 128)
	var nestedLists []*html.Node
	for c := li.FirstChild; c != nil && !sub.truncated; c = c.NextSibling {
		if c.Type == html.ElementNode && r.shouldSkip(c) {
			continue
		}
		if c.Type == html.ElementNode && c.Namespace == "" && (c.Data == "ul" || c.Data == "ol") {
			nestedLists = append(nestedLists, c)
			continue
		}
		r.renderNode(c, &sub, depth+1, listDepth, quoteDepth, inLink)
	}
	body := collapseSingleLine(sub.finish())
	if body != "" || len(nestedLists) > 0 {
		w.ensureNewlines(1)
		if body != "" {
			w.writeRawBlock(prefix + body)
		} else {
			w.writeRawBlock(strings.TrimRight(prefix, " "))
		}
	}
	for _, nl := range nestedLists {
		if w.truncated {
			break
		}
		r.renderList(nl, w, nl.Data == "ol", depth+1, listDepth, quoteDepth, inLink)
	}
}

func (r *mdRenderer) renderBlockquote(n *html.Node, w *mdWriter, depth, listDepth, quoteDepth int, inLink bool) {
	if quoteDepth >= maxMarkdownQuoteDepth {
		w.ensureNewlines(2)
		r.renderChildren(n, w, depth, listDepth, quoteDepth, inLink)
		w.ensureNewlines(2)
		return
	}
	sub := newMDWriter(w.remaining(), 256)
	r.renderChildren(n, &sub, depth, 0, quoteDepth+1, inLink)
	inner := sub.finish()
	if inner == "" {
		return
	}
	w.ensureNewlines(2)
	w.flushPending()
	lines := strings.Split(inner, "\n")
	for i, line := range lines {
		if w.truncated {
			break
		}
		if i > 0 {
			w.writeRaw("\n")
		}
		if line == "" {
			w.writeRaw(">")
		} else {
			w.writeRaw("> " + line)
		}
	}
	w.ensureNewlines(2)
}

func extractCodeLanguage(n *html.Node) string {
	cls, ok := nodeAttr(n, "class")
	if !ok || cls == "" {
		return ""
	}
	for tok := range strings.FieldsSeq(cls) {
		lower := strings.ToLower(tok)
		var lang string
		switch {
		case strings.HasPrefix(lower, "language-"):
			lang = tok[len("language-"):]
		case strings.HasPrefix(lower, "lang-"):
			lang = tok[len("lang-"):]
		default:
			continue
		}
		if clean := sanitizeCodeLang(lang); clean != "" {
			return clean
		}
	}
	return ""
}

func sanitizeCodeLang(s string) string {
	if len(s) > 32 {
		s = s[:32]
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-' || c == '+' || c == '#' || c == '.' {
			b.WriteByte(c)
		}
	}
	return strings.ToLower(b.String())
}

func findDirectChild(parent *html.Node, tag string) *html.Node {
	for c := parent.FirstChild; c != nil; c = c.NextSibling {
		if c.Type == html.ElementNode && c.Namespace == "" && c.Data == tag {
			return c
		}
	}
	return nil
}
