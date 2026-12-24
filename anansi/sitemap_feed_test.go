package anansi_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"iter"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type wave13Spider struct {
	name     string
	seed     func(context.Context) iter.Seq2[*anansi.Request, error]
	register func(*anansi.Router)
}

func (s *wave13Spider) Name() string { return s.name }
func (s *wave13Spider) Seed(ctx context.Context) iter.Seq2[*anansi.Request, error] {
	return s.seed(ctx)
}
func (s *wave13Spider) Register(r *anansi.Router) { s.register(r) }

type wave13Downloader struct {
	fn func(context.Context, *anansi.Attempt) (*anansi.Response, error)
}

func (d *wave13Downloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	return d.fn(ctx, attempt)
}
func (d *wave13Downloader) Close() error { return nil }

func gzipBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func TestParseSitemapURLSetAndOptions(t *testing.T) {
	xmlDoc := "\xef\xbb\xbf" + `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"
        xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">
  <url>
    <loc>https://example.com/a</loc>
    <lastmod>2026-03-15T10:20:30Z</lastmod>
    <changefreq>daily</changefreq>
    <priority>0.8</priority>
    <image:image>
      <image:loc>https://example.com/img-a.png</image:loc>
    </image:image>
  </url>
  <url>
    <loc>  https://example.com/b  </loc>
    <lastmod>2026-03-16</lastmod>
    <changefreq>weekly</changefreq>
    <priority>0.5</priority>
  </url>
  <url>
    <loc>https://example.com/c</loc>
  </url>
</urlset>`

	var got []anansi.SitemapEntry
	for entry, err := range anansi.ParseSitemap(strings.NewReader(xmlDoc)) {
		if err != nil {
			t.Fatalf("ParseSitemap error: %v", err)
		}
		got = append(got, entry)
	}
	if len(got) != 3 {
		t.Fatalf("got %d entries, want 3", len(got))
	}
	if got[0].Loc != "https://example.com/a" || got[0].ChangeFreq != "daily" || got[0].Priority != 0.8 || got[0].IsIndex {
		t.Fatalf("unexpected entry[0]: %+v", got[0])
	}
	wantT0 := time.Date(2026, 3, 15, 10, 20, 30, 0, time.UTC)
	if !got[0].LastMod.Equal(wantT0) {
		t.Fatalf("entry[0].LastMod = %v, want %v", got[0].LastMod, wantT0)
	}
	wantT1 := time.Date(2026, 3, 16, 0, 0, 0, 0, time.UTC)
	if got[1].Loc != "https://example.com/b" || !got[1].LastMod.Equal(wantT1) {
		t.Fatalf("unexpected entry[1]: %+v", got[1])
	}

	// MaxEntries stops cleanly without error.
	var limited []anansi.SitemapEntry
	for entry, err := range anansi.ParseSitemap(strings.NewReader(xmlDoc), anansi.WithSitemapMaxEntries(2)) {
		if err != nil {
			t.Fatalf("limited ParseSitemap error: %v", err)
		}
		limited = append(limited, entry)
	}
	if len(limited) != 2 || limited[1].Loc != "https://example.com/b" {
		t.Fatalf("limited entries = %+v, want 2 entries", limited)
	}
}

func TestParseSitemapGzipAndIndex(t *testing.T) {
	indexXML := `<?xml version="1.0" encoding="UTF-8"?>
<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <sitemap>
    <loc>https://example.com/s1.xml.gz</loc>
    <lastmod>2026-04-01T00:00:00Z</lastmod>
  </sitemap>
  <sitemap>
    <loc>https://example.com/s2.xml</loc>
  </sitemap>
</sitemapindex>`

	gz := gzipBytes(t, []byte(indexXML))

	// Auto-detect gzip magic bytes.
	var got []anansi.SitemapEntry
	for entry, err := range anansi.ParseSitemap(bytes.NewReader(gz)) {
		if err != nil {
			t.Fatalf("auto-gzip ParseSitemap error: %v", err)
		}
		got = append(got, entry)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2", len(got))
	}
	if !got[0].IsIndex || got[0].Loc != "https://example.com/s1.xml.gz" {
		t.Fatalf("unexpected index entry[0]: %+v", got[0])
	}
	if !got[1].IsIndex || got[1].Loc != "https://example.com/s2.xml" {
		t.Fatalf("unexpected index entry[1]: %+v", got[1])
	}

	// Explicit WithSitemapGzip(false) does not decompress gzip bytes.
	var sawErr error
	for _, err := range anansi.ParseSitemap(bytes.NewReader(gz), anansi.WithSitemapGzip(false)) {
		if err != nil {
			sawErr = err
			break
		}
	}
	if sawErr == nil {
		t.Fatal("expected XML error when WithSitemapGzip(false) receives gzip data")
	}

	// Explicit WithSitemapGzip(true) rejects plain XML.
	sawErr = nil
	for _, err := range anansi.ParseSitemap(strings.NewReader(indexXML), anansi.WithSitemapGzip(true)) {
		if err != nil {
			sawErr = err
			break
		}
	}
	if sawErr == nil {
		t.Fatal("expected gzip error when WithSitemapGzip(true) receives plain XML")
	}
}

func TestParseSitemapZipBombBounded(t *testing.T) {
	// Highly compressible XML that expands to > 64 KiB while compressed to < 1 KiB.
	var b strings.Builder
	b.WriteString(`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">`)
	for range 2000 {
		b.WriteString(`<url><loc>https://example.com/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa</loc></url>`)
	}
	b.WriteString(`</urlset>`)
	gz := gzipBytes(t, []byte(b.String()))
	if len(gz) >= 4096 {
		t.Fatalf("expected compact gzip test fixture, got %d bytes", len(gz))
	}

	var gotErr error
	for _, err := range anansi.ParseSitemap(bytes.NewReader(gz), anansi.WithSitemapMaxBytes(1024)) {
		if err != nil {
			gotErr = err
			break
		}
	}
	if !errors.Is(gotErr, anansi.ErrBodyTooLarge) {
		t.Fatalf("zip-bomb err = %v, want ErrBodyTooLarge", gotErr)
	}
	var btl *anansi.BodyTooLargeError
	if !errors.As(gotErr, &btl) || btl.Limit != 1024 {
		t.Fatalf("got %T (%v), want *BodyTooLargeError{Limit: 1024}", gotErr, gotErr)
	}
}

func TestSitemapRequestsValidationAndStreamingSpider(t *testing.T) {
	mixedXML := `<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>https://example.com/good-1</loc></url>
  <url><loc>file:///etc/passwd</loc></url>
  <url><loc>https://example.com/good-2</loc></url>
</urlset>`

	var reqs []*anansi.Request
	var errs []error
	for req, err := range anansi.SitemapRequests(strings.NewReader(mixedXML), anansi.WithPriority(7)) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		reqs = append(reqs, req)
	}
	if len(errs) != 1 || !errors.Is(errs[0], anansi.ErrBlockedAddress) {
		t.Fatalf("errs = %v, want 1 ErrBlockedAddress", errs)
	}
	if len(reqs) != 2 || reqs[0].URL != "https://example.com/good-1" || reqs[0].Priority != 7 || reqs[1].URL != "https://example.com/good-2" {
		t.Fatalf("unexpected valid reqs: %+v", reqs)
	}

	// Verify ParseSitemap works directly on Response.BodyStream inside Engine.
	childSitemap := gzipBytes(t, []byte(`<urlset><url><loc>https://example.com/leaf-1</loc></url><url><loc>https://example.com/leaf-2</loc></url></urlset>`))
	var mu sync.Mutex
	var visited []string

	dl := &wave13Downloader{
		fn: func(_ context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
			if attempt.Request.URL == "https://example.com/sitemap.xml.gz" {
				return &anansi.Response{
					Request:    attempt.Request,
					StatusCode: http.StatusOK,
					URL:        attempt.Request.URL,
					BodyStream: io.NopCloser(bytes.NewReader(childSitemap)),
				}, nil
			}
			return &anansi.Response{
				Request:    attempt.Request,
				StatusCode: http.StatusOK,
				URL:        attempt.Request.URL,
				Body:       []byte("ok"),
			}, nil
		},
	}

	spider := &wave13Spider{
		name: "sitemap-stream",
		seed: func(context.Context) iter.Seq2[*anansi.Request, error] {
			return anansi.SeedRequests(anansi.NewRequest(
				"https://example.com/sitemap.xml.gz",
				anansi.WithBodyMode(anansi.BodyStream),
				anansi.WithHandler("sitemap"),
			))
		},
		register: func(r *anansi.Router) {
			r.Handle("sitemap", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
				for entry, err := range anansi.ParseSitemap(resp.BodyStream) {
					if err != nil {
						return err
					}
					if err := scope.EmitRequest(anansi.NewRequest(entry.Loc, anansi.WithHandler("leaf"))); err != nil {
						return err
					}
				}
				return nil
			})
			r.Handle("leaf", func(_ context.Context, _ *anansi.Scope, resp *anansi.Response) error {
				mu.Lock()
				visited = append(visited, resp.URL)
				mu.Unlock()
				return nil
			})
		},
	}

	eng := anansi.NewEngine(
		anansi.WithDownloader(dl),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(5*time.Millisecond),
		anansi.WithRequestFlushInterval(5*time.Millisecond),
	)
	defer eng.Close()

	if err := eng.Run(context.Background(), spider); err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}
	if len(visited) != 2 {
		t.Fatalf("visited = %v, want 2 leaf URLs", visited)
	}
}

func TestParseFeedRSSAndAtom(t *testing.T) {
	rssDoc := "\xef\xbb\xbf" + `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/">
  <channel>
    <title>Anansi News</title>
    <item>
      <title>Release &mdash; v1.0</title>
      <link>https://example.com/posts/1</link>
      <guid>post-1</guid>
      <description>First summary</description>
      <pubDate>Mon, 2 Mar 2026 08:15:00 +0000</pubDate>
      <dc:creator>Alice</dc:creator>
      <category>go</category>
      <category>crawling</category>
    </item>
    <item>
      <title>Post 2</title>
      <link>https://example.com/posts/2</link>
      <guid>post-2</guid>
      <pubDate>Tue, 03 Mar 2026 09:00:00 GMT</pubDate>
      <author>bob@example.com</author>
    </item>
  </channel>
</rss>`

	var rssEntries []anansi.FeedEntry
	for e, err := range anansi.ParseFeed(strings.NewReader(rssDoc)) {
		if err != nil {
			t.Fatalf("ParseFeed RSS error: %v", err)
		}
		rssEntries = append(rssEntries, e)
	}
	if len(rssEntries) != 2 {
		t.Fatalf("got %d RSS entries, want 2", len(rssEntries))
	}
	if rssEntries[0].Title != "Release \u2014 v1.0" || rssEntries[0].Link != "https://example.com/posts/1" || rssEntries[0].ID != "post-1" {
		t.Fatalf("unexpected RSS entry[0]: %+v", rssEntries[0])
	}
	if rssEntries[0].Author != "Alice" || len(rssEntries[0].Categories) != 2 || rssEntries[0].Categories[1] != "crawling" {
		t.Fatalf("unexpected RSS author/categories: %+v", rssEntries[0])
	}
	wantRSSPub := time.Date(2026, 3, 2, 8, 15, 0, 0, time.UTC)
	if !rssEntries[0].Published.Equal(wantRSSPub) {
		t.Fatalf("RSS Published = %v, want %v", rssEntries[0].Published, wantRSSPub)
	}
	if rssEntries[1].Author != "bob@example.com" || rssEntries[1].Published.IsZero() {
		t.Fatalf("unexpected RSS entry[1]: %+v", rssEntries[1])
	}

	atomDoc := `<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Atom Feed</title>
  <entry>
    <title>Atom Entry 1</title>
    <link rel="self" href="https://example.com/atom/1.xml"/>
    <link rel="alternate" href="https://example.com/articles/1"/>
    <id>urn:uuid:atom-1</id>
    <published>2026-05-01T12:00:00Z</published>
    <updated>2026-05-02T14:30:00+02:00</updated>
    <summary>Short summary</summary>
    <author><name>Carol</name></author>
    <category term="tech" label="Technology"/>
    <category label="Spider"/>
  </entry>
  <entry>
    <title>Atom Entry 2</title>
    <link href="https://example.com/articles/2"/>
    <id>urn:uuid:atom-2</id>
    <content>Fallback content</content>
  </entry>
</feed>`

	var atomEntries []anansi.FeedEntry
	for e, err := range anansi.ParseFeed(strings.NewReader(atomDoc)) {
		if err != nil {
			t.Fatalf("ParseFeed Atom error: %v", err)
		}
		atomEntries = append(atomEntries, e)
	}
	if len(atomEntries) != 2 {
		t.Fatalf("got %d Atom entries, want 2", len(atomEntries))
	}
	if atomEntries[0].Link != "https://example.com/articles/1" || atomEntries[0].Author != "Carol" || atomEntries[0].Summary != "Short summary" {
		t.Fatalf("unexpected Atom entry[0]: %+v", atomEntries[0])
	}
	if len(atomEntries[0].Categories) != 2 || atomEntries[0].Categories[0] != "tech" || atomEntries[0].Categories[1] != "Spider" {
		t.Fatalf("unexpected Atom categories: %+v", atomEntries[0].Categories)
	}
	if !atomEntries[0].Published.Equal(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("Atom Published = %v", atomEntries[0].Published)
	}
	if !atomEntries[0].Updated.Equal(time.Date(2026, 5, 2, 12, 30, 0, 0, time.UTC)) {
		t.Fatalf("Atom Updated = %v", atomEntries[0].Updated)
	}
	if atomEntries[1].Link != "https://example.com/articles/2" || atomEntries[1].Summary != "Fallback content" {
		t.Fatalf("unexpected Atom entry[1]: %+v", atomEntries[1])
	}

	// Bounds: MaxEntries & MaxBytes.
	count := 0
	for _, err := range anansi.ParseFeed(strings.NewReader(atomDoc), anansi.WithFeedMaxEntries(1)) {
		if err != nil {
			t.Fatalf("MaxEntries err: %v", err)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("MaxEntries count = %d, want 1", count)
	}

	var capErr error
	for _, err := range anansi.ParseFeed(strings.NewReader(atomDoc), anansi.WithFeedMaxBytes(64)) {
		if err != nil {
			capErr = err
			break
		}
	}
	if !errors.Is(capErr, anansi.ErrBodyTooLarge) {
		t.Fatalf("MaxBytes err = %v, want ErrBodyTooLarge", capErr)
	}
}
