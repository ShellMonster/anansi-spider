# 选择器与 Feed

**模块：** `anansi`、`ext/selector` · **GoDoc：** [ext/selector](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/ext/selector)

Anansi Spider 将**零依赖核心解析工具**（JSON v2、链接提取、正则、XML Sitemap、RSS/Atom 订阅源）与 **`ext/selector`**（多字符集 HTML 解码、共享惰性 DOM 的 CSS/XPath、`gjson`、JSON-LD、Meta 标签及 LLM 友好的 GFM Markdown）清晰分离。

## 多字符集解析（`ext/selector`）

`selector.New(resp, opts...)` 将 `*anansi.Response` 包装为并发安全的 `*selector.Document`：

- **自动多字符集解码**：按 HTTP `Content-Type`、HTML `<meta charset>` 与 BOM/启发式特征惰性嗅探并解码 `utf-8`、`gbk`、`gb18030`、`big5`、`shift_jis` 等编码，受 `WithMaxDecodeBytes`（默认 `64 MiB`）边界保护。
- **共享惰性 DOM**：通过 `sync.Once` 至多解析一次 `golang.org/x/net/html` 树，并在 CSS（`goquery`）、XPath（`htmlquery`）、`JSONLD()`、`MetaMap()` 与 `Markdown()` 间共享复用。
- **有界绝对链接重写**：`selector.WithMakeAbsoluteLinks(true)` 按文档 Base URL（符合 WHATWG 规范）将相对 `href`/`src` 重写为绝对链接，且输出扩展受 `MaxDecodeBytes` 约束以防止放大攻击。
- **JSONPath（`gjson`）与正则**：`doc.JSON(path)`、`doc.JSONString(path)`、`doc.JSONInt(path)`、`doc.JSONArray(path)`、`doc.Re(pattern)` 与 `doc.ReFirst(pattern)` 均配备有界缓存。

### 结构化元数据与 LLM 友好 Markdown

- **`doc.JSONLD()`**：提取经校验的 `<script type="application/ld+json">` JSON 块（上限 `64` 块、单块 `2 MiB`、总计 `4 MiB`）。
- **`doc.MetaMap()`**：单次遍历 `<head>` 返回 `"title"`、安全解析后的 `"canonical"` 与小写键名的 `<meta name/property>` 值（上限 `512` 项、单值 `16 KiB`）。
- **`doc.Markdown(opts...)`**：将 HTML 转换为字节有界的 GFM Markdown（`DefaultMarkdownMaxBytes = 1 MiB`，硬上限 `16 MiB`，UTF-8 字符安全截断），自动剔除 `<script>`/`<style>` 与危险协议（`javascript:`、`vbscript:`、`data:`）。支持 `WithMarkdownMainContentOnly(true)`、`WithMarkdownKeepChrome(true)`、`WithMarkdownSkipSelectors(...)`、`WithMarkdownIncludeImages(false)` 与 `WithMarkdownMaxBytes(n)` 调优。

```go
package main

import (
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/ext/selector"
)

func parseArticle(resp *anansi.Response) (title string, links []string, md string, err error) {
	doc := selector.New(
		resp,
		selector.WithMakeAbsoluteLinks(true),
		selector.WithNormalizeNBSP(true),
	)

	title = doc.CSS("h1.title").First()
	links = doc.CSS("article a").Links()

	authors, err := doc.XPath("//meta[@name='author']/@content")
	if err != nil {
		return "", nil, "", err
	}
	_ = authors.First()

	_ = doc.JSONLD()
	_ = doc.MetaMap()

	md = doc.Markdown(
		selector.WithMarkdownMainContentOnly(true),
		selector.WithMarkdownSkipSelectors(".ads", ".related-posts"),
		selector.WithMarkdownMaxBytes(256<<10),
	)
	return title, links, md, nil
}
```

> [!TIP]
> 在 26 KiB HTML 样本上，`ext/selector` CSS（`166.19 µs`，`2,805` 次分配）与 XPath（`169.02 µs`）均比 Python `feapder`/`lxml` 快 **2.57 倍**，`gjson`（`4.59 µs`）比 Python 的 C `_json` 快 **2.33 倍** —— 完整报告见 [`benchmarks/RESULTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md)。

## Sitemap 与 RSS/Atom 订阅源

核心包 `package anansi` 零外部依赖直接将 XML Sitemap 与订阅源流式解析为 `iter.Seq2` 迭代器，默认带 `50 MiB` 体积上限保护：

- **`anansi.ParseSitemap(r, opts...)`**：流式解析 `<url>` 与 `<sitemap>` 索引条目（`SitemapEntry{Loc, LastMod, ChangeFreq, Priority, IsIndex}`），支持自动识别 gzip（`\x1f\x8b`）魔数（`WithSitemapGzip`、`WithSitemapMaxBytes`、`WithSitemapMaxEntries`）。
- **`anansi.SitemapRequests(r, reqOpts...)`**：直接将 Sitemap 流转换为可直接用于 `Spider.Seed` 的 `iter.Seq2[*anansi.Request, error]`。
- **`anansi.ParseFeed(r, opts...)`**：统一流式解析 **RSS 2.0** 与 **Atom 1.0** 订阅源，输出规范化 `FeedEntry{Title, Link, ID, Summary, Published, Updated, Author, Categories}`（`WithFeedMaxBytes`、`WithFeedMaxEntries`）。

```go
package main

import (
	"bytes"
	"context"
	"iter"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func seedFromSitemapAndFeed(_ context.Context, sitemapBytes, feedBytes []byte) iter.Seq2[*anansi.Request, error] {
	return func(yield func(*anansi.Request, error) bool) {
		for req, err := range anansi.SitemapRequests(bytes.NewReader(sitemapBytes), anansi.WithHandler("page")) {
			if !yield(req, err) {
				return
			}
		}
		for entry, err := range anansi.ParseFeed(bytes.NewReader(feedBytes), anansi.WithFeedMaxEntries(500)) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(anansi.NewRequest(entry.Link, anansi.WithHandler("article")), nil) {
				return
			}
		}
	}
}
```

## 下一步

- [管线、增量与 Blob](pipelines-storage.md) — 将解析出的强类型结构体批量写入 SQL/Mongo/CSV/JSONL 管线
- [JS 与无头浏览器](browser-rod.md) — 使用 `ext/js` 提取 SSR 状态或使用 `ext/rod` 渲染 SPA
- [常用工具](utilities.md) — 清洗脏文本（`CleanText`）、解析日期（`ParseWebTime`）与剥离追踪参数
