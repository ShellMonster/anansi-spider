package selector

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/PuerkitoBio/goquery"
	"github.com/antchfx/htmlquery"
	"github.com/tidwall/gjson"
	"golang.org/x/net/html"
)

// CSS executes a CSS selector query against the lazily parsed goquery document.
func (d *Document) CSS(query string) Selection {
	if d == nil {
		return Selection{}
	}
	doc, err := d.cssDocument()
	dec, _ := d.decode()
	base := dec.parsedBase
	origin := dec.baseOrigin
	if base == nil {
		base = d.parsed
		origin = d.baseOrigin
	}
	if err != nil || doc == nil {
		return Selection{base: base, baseOrigin: origin, normalizeNBSP: d.opts.normalizeNBSP}
	}
	var sel *goquery.Selection
	if m, ok := compileCachedCSS(query); ok {
		sel = doc.FindMatcher(m)
	} else {
		sel = doc.Find(query)
	}
	return Selection{
		sel:           sel,
		base:          base,
		baseOrigin:    origin,
		normalizeNBSP: d.opts.normalizeNBSP,
	}
}

// XPath evaluates an XPath expression against the lazily parsed HTML DOM tree.
// Returns an error if the XPath expression is invalid or parsing fails.
func (d *Document) XPath(expr string) (XPathList, error) {
	if d == nil {
		return XPathList{}, nil
	}
	root, err := d.xpathDocument()
	if err != nil {
		return XPathList{}, fmt.Errorf("selector: parse HTML for xpath: %w", err)
	}
	nodes, err := htmlquery.QueryAll(root, expr)
	if err != nil {
		return XPathList{}, fmt.Errorf("selector: evaluate xpath %q: %w", expr, err)
	}
	return XPathList{
		nodes:         nodes,
		normalizeNBSP: d.opts.normalizeNBSP,
	}, nil
}

// JSON evaluates a gjson path expression against the decoded UTF-8 document.
func (d *Document) JSON(path string) gjson.Result {
	if d == nil {
		return gjson.Result{}
	}
	return gjson.Get(d.Text(), path)
}

// JSONString returns the string value at the given gjson path.
func (d *Document) JSONString(path string) string {
	return d.JSON(path).String()
}

// JSONInt returns the int64 value at the given gjson path.
func (d *Document) JSONInt(path string) int64 {
	return d.JSON(path).Int()
}

// JSONArray returns the slice of gjson.Result elements at the given gjson path.
func (d *Document) JSONArray(path string) []gjson.Result {
	return d.JSON(path).Array()
}

// Re returns all non-overlapping matches of pattern in the decoded UTF-8 text.
// Compiled regular expressions are cached across calls.
func (d *Document) Re(pattern string) ([]string, error) {
	re, err := compileCachedRegex(pattern)
	if err != nil {
		return nil, err
	}
	if d == nil {
		return nil, nil
	}
	text := d.Text()
	if text == "" {
		return nil, nil
	}
	return re.FindAllString(text, -1), nil
}

// ReFirst returns the first match of pattern in the decoded UTF-8 text and
// whether a match was found. Compiled regular expressions are cached across calls.
func (d *Document) ReFirst(pattern string) (string, bool, error) {
	re, err := compileCachedRegex(pattern)
	if err != nil {
		return "", false, err
	}
	if d == nil {
		return "", false, nil
	}
	text := d.Text()
	if text == "" {
		return "", false, nil
	}
	loc := re.FindStringIndex(text)
	if loc == nil {
		return "", false, nil
	}
	return text[loc[0]:loc[1]], true, nil
}

// Selection wraps a *goquery.Selection with ergonomic extraction helpers and
// automatic base-URL resolution for links.
type Selection struct {
	sel           *goquery.Selection
	base          *url.URL
	baseOrigin    string
	normalizeNBSP bool
}

// CSS runs a sub-selector query scoped to the elements in this Selection.
func (s Selection) CSS(query string) Selection {
	if s.sel == nil {
		return Selection{base: s.base, baseOrigin: s.baseOrigin, normalizeNBSP: s.normalizeNBSP}
	}
	var sel *goquery.Selection
	if m, ok := compileCachedCSS(query); ok {
		sel = s.sel.FindMatcher(m)
	} else {
		sel = s.sel.Find(query)
	}
	return Selection{
		sel:           sel,
		base:          s.base,
		baseOrigin:    s.baseOrigin,
		normalizeNBSP: s.normalizeNBSP,
	}
}

// First returns the text content of the first matched element, or "" if empty.
func (s Selection) First() string {
	if s.sel == nil || s.sel.Length() == 0 {
		return ""
	}
	txt := s.sel.First().Text()
	if s.normalizeNBSP {
		txt = strings.ReplaceAll(txt, "\u00a0", " ")
	}
	return txt
}

// All returns the text content of every matched element in document order.
func (s Selection) All() []string {
	if s.sel == nil || s.sel.Length() == 0 {
		return nil
	}
	out := make([]string, 0, s.sel.Length())
	s.sel.Each(func(_ int, item *goquery.Selection) {
		txt := item.Text()
		if s.normalizeNBSP {
			txt = strings.ReplaceAll(txt, "\u00a0", " ")
		}
		out = append(out, txt)
	})
	return out
}

// Attr returns the named attribute value of the first matched element.
func (s Selection) Attr(name string) (string, bool) {
	if s.sel == nil || s.sel.Length() == 0 {
		return "", false
	}
	return s.sel.First().Attr(name)
}

// Attrs returns the named attribute values from all matched elements that
// define the attribute.
func (s Selection) Attrs(name string) []string {
	if s.sel == nil || s.sel.Length() == 0 {
		return nil
	}
	out := make([]string, 0, s.sel.Length())
	s.sel.Each(func(_ int, item *goquery.Selection) {
		if v, ok := item.Attr(name); ok {
			out = append(out, v)
		}
	})
	return out
}

// HTML returns the inner HTML of the first matched element.
func (s Selection) HTML() (string, error) {
	if s.sel == nil || s.sel.Length() == 0 {
		return "", nil
	}
	return s.sel.First().Html()
}

// Each invokes fn for every matched element in document order.
func (s Selection) Each(fn func(i int, item Selection)) {
	if s.sel == nil || fn == nil {
		return
	}
	s.sel.Each(func(i int, item *goquery.Selection) {
		fn(i, Selection{
			sel:           item,
			base:          s.base,
			baseOrigin:    s.baseOrigin,
			normalizeNBSP: s.normalizeNBSP,
		})
	})
}

// Links extracts href links from the matched elements (or descendant <a href>
// elements when a matched element itself has no href) and resolves relative
// references against the Document's base URL.
func (s Selection) Links() []string {
	if s.sel == nil || len(s.sel.Nodes) == 0 {
		return nil
	}
	out := make([]string, 0, len(s.sel.Nodes))
	for _, n := range s.sel.Nodes {
		if href, ok := elemAttr(n, "href"); ok {
			if resolved, ok := resolveLinkURLFast(href, s.base, s.baseOrigin); ok {
				out = append(out, resolved)
			}
			continue
		}
		walkDescendantAHref(n, s.base, s.baseOrigin, &out)
	}
	return out
}

func elemAttr(n *html.Node, name string) (string, bool) {
	if n == nil || n.Type != html.ElementNode {
		return "", false
	}
	return nodeAttr(n, name)
}

func walkDescendantAHref(root *html.Node, base *url.URL, baseOrigin string, out *[]string) {
	for child := root.FirstChild; child != nil; child = child.NextSibling {
		if child.Type == html.ElementNode && child.Data == "a" {
			if href, ok := elemAttr(child, "href"); ok {
				if resolved, ok := resolveLinkURLFast(href, base, baseOrigin); ok {
					*out = append(*out, resolved)
				}
			}
		}
		if child.FirstChild != nil {
			walkDescendantAHref(child, base, baseOrigin, out)
		}
	}
}

// Count returns the number of matched elements.
func (s Selection) Count() int {
	if s.sel == nil {
		return 0
	}
	return s.sel.Length()
}

// XPathList holds the ordered list of HTML nodes returned by an XPath query.
type XPathList struct {
	nodes         []*html.Node
	normalizeNBSP bool
}

// First returns the inner text of the first matched node, or "" if empty.
func (x XPathList) First() string {
	if len(x.nodes) == 0 {
		return ""
	}
	txt := htmlquery.InnerText(x.nodes[0])
	if x.normalizeNBSP {
		txt = strings.ReplaceAll(txt, "\u00a0", " ")
	}
	return txt
}

// All returns the inner text of every matched node in document order.
func (x XPathList) All() []string {
	if len(x.nodes) == 0 {
		return nil
	}
	out := make([]string, 0, len(x.nodes))
	for _, n := range x.nodes {
		txt := htmlquery.InnerText(n)
		if x.normalizeNBSP {
			txt = strings.ReplaceAll(txt, "\u00a0", " ")
		}
		out = append(out, txt)
	}
	return out
}

// Attr returns the named attribute value of the first matched node.
func (x XPathList) Attr(name string) (string, bool) {
	if len(x.nodes) == 0 {
		return "", false
	}
	return nodeAttr(x.nodes[0], name)
}

// Attrs returns the named attribute values from all matched nodes that define
// the attribute.
func (x XPathList) Attrs(name string) []string {
	if len(x.nodes) == 0 {
		return nil
	}
	out := make([]string, 0, len(x.nodes))
	for _, n := range x.nodes {
		if v, ok := nodeAttr(n, name); ok {
			out = append(out, v)
		}
	}
	return out
}

// Count returns the number of matched nodes.
func (x XPathList) Count() int {
	return len(x.nodes)
}

// Nodes returns the underlying slice of matched *html.Node values.
func (x XPathList) Nodes() []*html.Node {
	return x.nodes
}

func nodeAttr(n *html.Node, name string) (string, bool) {
	if n == nil {
		return "", false
	}
	for _, a := range n.Attr {
		if strings.EqualFold(a.Key, name) {
			return a.Val, true
		}
	}
	return "", false
}
