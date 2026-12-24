package anansi

import (
	"bufio"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"strings"
	"time"
)

const defaultMaxFeedBytes int64 = 50 << 20 // 50 MiB bounded feed read cap

// FeedEntry represents a normalized item streamed from an RSS 2.0 or Atom 1.0
// XML syndication feed.
type FeedEntry struct {
	Title      string
	Link       string
	ID         string
	Summary    string
	Published  time.Time
	Updated    time.Time
	Author     string
	Categories []string
}

type feedConfig struct {
	maxEntries int
	maxBytes   int64
}

// FeedOption configures ParseFeed streaming limits.
type FeedOption func(*feedConfig)

// WithFeedMaxEntries caps the maximum number of entries yielded by ParseFeed.
// Values <= 0 allow unlimited entries.
func WithFeedMaxEntries(n int) FeedOption {
	return func(c *feedConfig) {
		if n <= 0 {
			c.maxEntries = 0
			return
		}
		c.maxEntries = n
	}
}

// WithFeedMaxBytes sets the maximum number of bytes ParseFeed will read from r
// before aborting with *BodyTooLargeError. Defaults to 50 MiB. Values <= 0
// reset to the default cap.
func WithFeedMaxBytes(limit int64) FeedOption {
	return func(c *feedConfig) {
		if limit <= 0 {
			c.maxBytes = defaultMaxFeedBytes
			return
		}
		if limit > math.MaxInt64-1 {
			limit = math.MaxInt64 - 1
		}
		c.maxBytes = limit
	}
}

type xmlRSSItem struct {
	Title       string   `xml:"title"`
	Link        string   `xml:"link"`
	GUID        string   `xml:"guid"`
	Description string   `xml:"description"`
	Encoded     string   `xml:"http://purl.org/rss/1.0/modules/content/ encoded"`
	PubDate     string   `xml:"pubDate"`
	DCDate      string   `xml:"http://purl.org/dc/elements/1.1/ date"`
	Author      string   `xml:"author"`
	DCCreator   string   `xml:"http://purl.org/dc/elements/1.1/ creator"`
	Categories  []string `xml:"category"`
}

type xmlAtomLink struct {
	Rel  string `xml:"rel,attr"`
	Href string `xml:"href,attr"`
}

type xmlAtomAuthor struct {
	Name  string `xml:"name"`
	Email string `xml:"email"`
}

type xmlAtomCategory struct {
	Term  string `xml:"term,attr"`
	Label string `xml:"label,attr"`
	Text  string `xml:",chardata"`
}

type xmlAtomEntry struct {
	Title      string            `xml:"title"`
	Links      []xmlAtomLink     `xml:"link"`
	ID         string            `xml:"id"`
	Summary    string            `xml:"summary"`
	Content    string            `xml:"content"`
	Published  string            `xml:"published"`
	Updated    string            `xml:"updated"`
	Author     xmlAtomAuthor     `xml:"author"`
	Categories []xmlAtomCategory `xml:"category"`
}

// ParseFeed streams entries from an RSS 2.0 (<rss><channel><item>) or Atom 1.0
// (<feed><entry>) XML document in O(1) memory using Go's stdlib
// encoding/xml.Decoder.
//
// Reads are strictly bounded by WithFeedMaxBytes (default 50 MiB), returning
// *BodyTooLargeError if exceeded. Supports RFC 1123, RFC 822, and RFC 3339
// timestamps and works cleanly with both Spider.Seed and Response.BodyStream.
func ParseFeed(r io.Reader, opts ...FeedOption) iter.Seq2[FeedEntry, error] {
	cfg := feedConfig{
		maxBytes: defaultMaxFeedBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(yield func(FeedEntry, error) bool) {
		if r == nil {
			yield(FeedEntry{}, errors.New("anansi: feed reader must not be nil"))
			return
		}

		maxBytes := cfg.maxBytes
		if maxBytes <= 0 {
			maxBytes = defaultMaxFeedBytes
		}
		if maxBytes > math.MaxInt64-1 {
			maxBytes = math.MaxInt64 - 1
		}

		lr := &io.LimitedReader{R: r, N: maxBytes + 1}
		br := bufio.NewReader(lr)
		skipUTF8BOM(br)

		dec := xml.NewDecoder(br)
		dec.Entity = xml.HTMLEntity

		const (
			feedNone = iota
			feedRSS
			feedAtom
		)
		mode := feedNone
		count := 0

		for {
			tok, err := dec.Token()
			if err != nil {
				if lr.N <= 0 {
					yield(FeedEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				if errors.Is(err, io.EOF) {
					return
				}
				yield(FeedEntry{}, fmt.Errorf("anansi: parse feed: %w", err))
				return
			}

			se, ok := tok.(xml.StartElement)
			if !ok {
				continue
			}

			local := strings.ToLower(se.Name.Local)
			if mode == feedNone {
				switch local {
				case "rss", "rdf":
					mode = feedRSS
				case "feed":
					mode = feedAtom
				}
				continue
			}

			switch {
			case mode == feedRSS && local == "item":
				var raw xmlRSSItem
				if err := dec.DecodeElement(&raw, &se); err != nil {
					if lr.N <= 0 {
						yield(FeedEntry{}, &BodyTooLargeError{Limit: maxBytes})
						return
					}
					yield(FeedEntry{}, fmt.Errorf("anansi: decode rss item: %w", err))
					return
				}
				if lr.N <= 0 {
					yield(FeedEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				entry := convertRSSItem(raw)
				count++
				if !yield(entry, nil) {
					return
				}
				if cfg.maxEntries > 0 && count >= cfg.maxEntries {
					return
				}

			case mode == feedAtom && local == "entry":
				var raw xmlAtomEntry
				if err := dec.DecodeElement(&raw, &se); err != nil {
					if lr.N <= 0 {
						yield(FeedEntry{}, &BodyTooLargeError{Limit: maxBytes})
						return
					}
					yield(FeedEntry{}, fmt.Errorf("anansi: decode atom entry: %w", err))
					return
				}
				if lr.N <= 0 {
					yield(FeedEntry{}, &BodyTooLargeError{Limit: maxBytes})
					return
				}
				entry := convertAtomEntry(raw)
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

func convertRSSItem(raw xmlRSSItem) FeedEntry {
	summary := strings.TrimSpace(raw.Description)
	if summary == "" {
		summary = strings.TrimSpace(raw.Encoded)
	}
	pubRaw := strings.TrimSpace(raw.PubDate)
	if pubRaw == "" {
		pubRaw = strings.TrimSpace(raw.DCDate)
	}
	author := strings.TrimSpace(raw.Author)
	if author == "" {
		author = strings.TrimSpace(raw.DCCreator)
	}
	var cats []string
	for _, c := range raw.Categories {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			cats = append(cats, trimmed)
		}
	}
	return FeedEntry{
		Title:      strings.TrimSpace(raw.Title),
		Link:       strings.TrimSpace(raw.Link),
		ID:         strings.TrimSpace(raw.GUID),
		Summary:    summary,
		Published:  parseFeedTime(pubRaw),
		Author:     author,
		Categories: cats,
	}
}

func convertAtomEntry(raw xmlAtomEntry) FeedEntry {
	link := selectAtomLink(raw.Links)
	summary := strings.TrimSpace(raw.Summary)
	if summary == "" {
		summary = strings.TrimSpace(raw.Content)
	}
	author := strings.TrimSpace(raw.Author.Name)
	if author == "" {
		author = strings.TrimSpace(raw.Author.Email)
	}
	var cats []string
	for _, c := range raw.Categories {
		val := strings.TrimSpace(c.Term)
		if val == "" {
			val = strings.TrimSpace(c.Label)
		}
		if val == "" {
			val = strings.TrimSpace(c.Text)
		}
		if val != "" {
			cats = append(cats, val)
		}
	}
	return FeedEntry{
		Title:      strings.TrimSpace(raw.Title),
		Link:       link,
		ID:         strings.TrimSpace(raw.ID),
		Summary:    summary,
		Published:  parseFeedTime(raw.Published),
		Updated:    parseFeedTime(raw.Updated),
		Author:     author,
		Categories: cats,
	}
}

func selectAtomLink(links []xmlAtomLink) string {
	var fallback string
	for _, l := range links {
		href := strings.TrimSpace(l.Href)
		if href == "" {
			continue
		}
		rel := strings.ToLower(strings.TrimSpace(l.Rel))
		if rel == "" || rel == "alternate" {
			return href
		}
		if fallback == "" {
			fallback = href
		}
	}
	return fallback
}

var feedTimeLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	time.RFC1123Z,
	time.RFC1123,
	time.RFC822Z,
	time.RFC822,
	"Mon, 2 Jan 2006 15:04:05 -0700",
	"Mon, 2 Jan 2006 15:04:05 MST",
	"2 Jan 2006 15:04:05 -0700",
	"2 Jan 2006 15:04:05 MST",
	"Mon, 02 Jan 2006 15:04:05 -0700",
	"Mon, 02 Jan 2006 15:04:05 MST",
	"2006-01-02T15:04:05-07:00",
	"2006-01-02T15:04:05Z",
	"2006-01-02 15:04:05 -0700",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

func parseFeedTime(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	for _, layout := range feedTimeLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return time.Time{}
}
