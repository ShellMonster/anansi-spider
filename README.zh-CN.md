# Anansi Spider

[English](README.md) | 简体中文

高性能分布式 **Go 1.27** 网络爬虫框架，基于零依赖核心 SPI、Mercator 双层调度、两阶段 GCRA + TTL 并发槽限速、M:N 延迟提交屏障与列式批量入库管线构建。

## 核心特性

- **零依赖 Go 1.27 核心**：根包 `package anansi` 纯标准库实现（`encoding/json/v2`、`uuid.NewV7()`、`iter.Seq2`、泛型方法）；重型驱动全部解耦在独立 `ext/*` 子模块。
- **高吞吐与有界内存**：万页抓取达 `16,390.0 QPS`、峰值 RSS 仅 `49.34 MiB`（冷启动 `6.29 ms`，空闲 RSS `11.98 MiB`）。
- **Mercator 调度与两阶段限速**：分桶就绪 + 优先级 `Frontier`、原子 GCRA 节流 `ReservePacing`、TTL 租约并发槽 `AcquireSlot` 及解耦 `EgressPlanner`。
- **Ack 后去重与列式管线**：引用计数 `CommitBarrier`、严格 Ack 后执行的 64 分片 Bloom（`2.2 B/URL`），以及 `32.00M items/s` 列式 `ItemBatch`（PostgreSQL、MySQL、MongoDB、Redis Streams、CSV、JSONL）。
- **反爬与三层 JS 执行栈**：`ext/tls`（Chrome 144–150 画像、JA3/Akamai H2）、`AntiBotClassifierMiddleware` / `WithSoftBlockDefer` + `SessionPool`、`ext/js` 纯 Go `sobek` 沙箱与 `ext/rod`（隐身 Chromium、`WithLightweightCDP`、`RenderSpec`、XHR 捕获、本地 SSRF 代理）。
- **多字符集解析与 LLM Markdown**：`ext/selector` 惰性解码 `gbk`/`gb18030`/`big5`/`shift_jis`/`utf-8`，支持 CSS、XPath、JSON、正则、零新增依赖 `JSONLD()`、`MetaMap()` 及有界 GFM `Markdown()`。
- **断点续爬与增量抓取**：支持单机检查点（`WithCheckpointDir` + 分桶冷却）与分布式 Redis/SQL 后端（`PostgresFrontier`/`MySQLFrontier` + `CooldownStore`），内置 `WithCrawlBudget`、`WithMaxDepth`、`304` 条件抓取及 `DeltaPipeline`。
- **独立客户端与运维能力**：独立 `anansi.Client`、`Engine.Pause`/`Resume`、只读 `/metrics` 管理端点、流式 `FSBlobStore` 及 SSOT 脱敏 `testkit` VCR 录制回放。
- **抓取合规治理**：**`robots.txt` 默认严格关闭**（需通过 `WithRobotsGuard` 显式启用）。

## 模块一览

| 模块 | 导入路径 | 核心职责 |
| :--- | :--- | :--- |
| `.`（[`anansi/`](anansi/)） | `github.com/ShellMonster/anansi-spider/anansi` | 零依赖核心 SPI、`Engine`、`AirSpider`、`Client`、`HTTPDownloader`、`SafeDialer`、`SessionPool`、检查点、CSV/JSONL、`FSBlobStore` |
| [`ext/redis`](ext/redis/) | `.../ext/redis` | Cluster 分片 Mercator `Frontier`、双模式 `BloomFilter`、GCRA/Slot `RateLimiter`、`ProxyPool`、`AccountPool`、`CooldownStore`、`Lock`、`Cache`、`StreamPipeline` |
| [`ext/sql`](ext/sql/) | `.../ext/sql` | PostgreSQL `UNNEST` 与 MySQL Upsert 管线、`PostgresFrontier`/`MySQLFrontier`、`CooldownStore`、`TaskStore`/`BatchStore`、`MySQLDistributedLock` |
| [`ext/rod`](ext/rod/) | `.../ext/rod` | 池化隐身无头 Chromium `RenderDownloader`、`WithLightweightCDP`、隐身 `BrowserContext`、`RenderSpec`、XHR 捕获与 SSRF 防护代理 |
| [`ext/tls`](ext/tls/) | `.../ext/tls` | 单引擎 `bogdanfinn/tls-client` TLS/H2/H3 模拟（Chrome 144–150、`ParseJA3` + `ParseAkamaiH2`）、`SafeDialer` 对齐、`EvictSession` |
| [`ext/selector`](ext/selector/) | `.../ext/selector` | 多字符集惰性 CSS、XPath、JSON（`gjson`）、正则、`JSONLD()`、`MetaMap()`、有界 GFM `Markdown()` |
| [`ext/mongo`](ext/mongo/) | `.../ext/mongo` | 列式 `ItemBatch` 分块写入 MongoDB v2 `BulkWrite` Upsert/Ignore 管线 |
| [`ext/js`](ext/js/) | `.../ext/js` | 纯 Go 零 CGO 沙箱 ECMAScript 执行器（`grafana/sobek`），适用于 SSR 状态提取与纯 JS 签名计算 |

同时包含：[`cmd/anansi`](cmd/anansi/)（CLI）、[`testkit/`](testkit/)（SPI 一致性与 VCR）、[`examples/`](examples/)（可运行示例）、[`e2e/`](e2e/)（跨模块测试）及 [`benchmarks/`](benchmarks/)（可复现基准测试）。

## 安装

需要 **Go 1.27+**。

```sh
# 核心框架（零外部依赖）
go get github.com/ShellMonster/anansi-spider/anansi

# 按需引入独立扩展模块
go get github.com/ShellMonster/anansi-spider/ext/redis
go get github.com/ShellMonster/anansi-spider/ext/sql
go get github.com/ShellMonster/anansi-spider/ext/mongo
go get github.com/ShellMonster/anansi-spider/ext/tls
go get github.com/ShellMonster/anansi-spider/ext/rod
go get github.com/ShellMonster/anansi-spider/ext/selector
go get github.com/ShellMonster/anansi-spider/ext/js
```

## 快速开始

```go
package main

import (
	"context"
	"iter"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Article struct {
	ID    int64  `anansi:"id,unique"`
	Title string `anansi:"title,update"`
	URL   string `anansi:"url"`
}

func (Article) TableName() string { return "articles" }

type MySpider struct{}

func (MySpider) Name() string { return "articles" }
func (MySpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{"https://example.com/articles"}, anansi.WithHandler("list"))
}
func (MySpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := s.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})
	r.Handle("detail", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		return s.EmitItem[Article](Article{URL: resp.URL})
	})
}

func main() {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		MySpider{},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		panic(err)
	}
	defer eng.Close()

	if err := eng.Start(context.Background()); err != nil {
		panic(err)
	}
}
```

直接运行仓库内置的自包含示例：

```sh
go run ./examples/air_spider
go run ./examples/standalone_client
go run ./examples/control_plane_pipeline
```

## 性能基准

大规模本地端到端抓取（`10,001` 唯一页，`300k` 链接，`16` 并发，3 次运行中位数），环境：Apple M5 Pro、`go1.27.3`、`colly v2.3.0`、`feapder 1.9.3`：

| 框架 | 有效抓取耗时 | 去重吞吐（页/秒） | 进程墙钟耗时 | 峰值 RSS（MiB） | CPU User + Sys | 原始请求页数 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`anansi-spider`** | **610.19 ms** | **16,390.0 QPS** | **618.46 ms** | **49.34 MiB** | **5.57 s** (4.55u + 1.02s) | 10,541 (17,212.0 raw QPS) |
| **`gocolly/colly/v2`** | 1,977.11 ms | 5,058.4 QPS | 2,017.22 ms | 3,817.52 MiB | 23.88 s (21.26u + 2.62s) | 24,658 (12,583.7 raw QPS) |
| **Python `feapder 1.9.3`**（active / full\*） | 10,613.72 ms / 11,050.57 ms | 942.3 / 905.0 QPS | 11,775.35 ms | 71.38 MiB | 13.06 s (11.34u + 1.72s) | 10,001 (942.3 raw QPS) |

- **不变量 4（Ack 后去重）**：`Filter.AddBatch` 严格在 `Frontier.AckBatch` 成功后执行（配合幂等 Upsert），在 30 倍扇入下产生 `5.4%` 至少一次重投（`10,541` 次原始请求），同时仍比 `colly/v2` 快 **3.24 倍**且峰值 RSS 低 **77.4 倍**。
- **\*`feapder` 完成轮询**：`feapder.AirSpider` 以 1 秒间隔轮询完成状态（`tools.delay_time(1)`），因此同时报告有效抓取耗时（至第 `10,000` 条记录刷盘）与完整 `start()/join()` 耗时。

本地复现：`./benchmarks/run_all.sh` — 全规模（`500`/`2k`/`10k`）与微基准详见 [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md)。

## 反爬与隐身实测

针对公开反爬与指纹检测站点的实测结果（`v0.1.0` / `main @ ba8681f`，macOS arm64 / Chrome for Testing 156），涵盖 **`ext/rod` 隐身 Chromium**（独立 `WithStealth(true)` 及 `WithStealth(true)` + `IdentityMiddleware(ProfileChrome150)` 两种模式）与 **`ext/tls`**（`ProfileChrome150` + `IdentityMiddleware`）：

| 检测站点 / 目标 | 模块与模式 | 实测结果 | 已验证关键信号 |
| :--- | :--- | :--- | :--- |
| **Rebrowser Bot Detector** (`bot-detector.rebrowser.net`) | `ext/rod`（`WithStealth(true)` ± `IdentityMiddleware`） | **全部主动检测通过** | `runtimeEnableLeak`、`navigatorWebdriver`、`ipcFloodingProtection`、`platformMismatch`、`headless`（"No signs of headless Chrome"）、`workerConsistency`、`nativeTampering`、`useragent` 全绿；通过 `Page.createIsolatedWorld` 未触发 `mainWorldExecution` 与 `sourceUrlLeak` |
| **DeviceAndBrowserInfo** (`are_you_a_bot`) | `ext/rod`（独立模式 & `ProfileChrome150`） | **You are human!** | `isBot: false`（`0/22` 项机器人标记，`hasInconsistentWorkerValues: false`） |
| **BrowserScan** (`bot-detection`) | `ext/rod`（独立模式 & `ProfileChrome150`） | **Normal** | 全部 4 项指标（`Webdriver`、`User-Agent`、`CDP`、`Navigator`）正常 |
| **Pixelscan** (`bot-check`) | `ext/rod`（独立模式 & `ProfileChrome150`） | **You're Definitely a Human** | `Navigator 73/73`、`Webdriver 37/37`、`CDP 2/2`、`User Agent` 全部通过 |
| **CreepJS** | `ext/rod`（独立模式 & `ProfileChrome150`） | **0% headless · 0% stealth** | `webDriverIsOn: false`、`hasHeadlessUA: false`、`hasHeadlessWorkerUA: false`、`uaDataIsBlank: false` |
| **SannySoft & Intoli** | `ext/rod`（独立模式 & `ProfileChrome150`） | **100% 通过** | 原生 `navigator.webdriver === false`，零 `HeadlessChrome/` UA 泄露 |
| **BrowserLeaks JS, WebGL & WebRTC** | `ext/rod`（独立模式 & `ProfileChrome150`） | **桌面环境指标正常 · 无 WebRTC 泄露** | `1366×856` 窗口/屏幕几何尺寸（无 `800×600` 黑边），`languages` 与 `userAgentData`（`Google Chrome` 品牌）有效，`WebRTC ✔ No Leak`（通过 `Default/Preferences` 实现 `0` 非代理 UDP 候选泄露） |
| **FingerprintJS BotD, Brotector & OverpoweredJS** | `ext/rod`（独立模式 & `ProfileChrome150`） | **真人判定 · 0 分 · 全项通过** | `You are not a bot.` / `avg-score: 0` / `Anomaly checks: all clear`；`TZP` `shared worker [✓ match]` 与 `en-US` `Intl` 一致 |
| **`tls.peet.ws` / `tls.browserleaks.com` / `tools.scrapfly.io` / `fp.impersonate.pro`** | `ext/tls`（`ProfileChrome150` + `IdentityMiddleware`） | **Chrome 150 H2/H3/JA4 精确匹配** | JA4 `t13d1517h2_8daaf6152771_cb7bf5808d99`、Akamai H2 `52d84b11737d980aef856699f885ca86`、已验证 `HTTP/3`（`WithEnableHTTP3(true)` 于 `fp.impersonate.pro` 与 Cloudflare `http=http/3`）、RFC 9218 `Priority`（`u=0, i` / `u=1, i`）、`ModeFetch` `Accept: */*`、W3C `DeriveSecFetchSite` + `Origin`/`Content-Type` 报文头序，100% 匹配 SSOT `ChromeHeaderOrder()` |

- **环境说明**：实测结果采集于 macOS arm64（原生 Metal GPU；无 GPU 的 Linux 容器会暴露 SwiftShader WebGL），且公开检测站点的启发式规则会持续演进。TLS/会话画像与隐身浏览器配置详见 [`docs/zh-cn/guide/anti-bot-sessions.md`](docs/zh-cn/guide/anti-bot-sessions.md) 与 [`docs/zh-cn/guide/browser-rod.md`](docs/zh-cn/guide/browser-rod.md)。

## 文档导航

- **在线文档站（Docsify）**：[简体中文](https://shellmonster.github.io/anansi-spider/#/zh-cn/) | [English](https://shellmonster.github.io/anansi-spider/) — 完整双语指南与参考（本地预览：`python3 -m http.server -d docs 3000`）。
- [`docs/zh-cn/recipes.md`](docs/zh-cn/recipes.md) — 生产级实践示例（`Client`、反爬与会话、`ext/rod`、`ext/selector`、续爬与增量、分布式 Redis/SQL/Mongo、Day-2 运维）、CLI 及开发测试指南。
- [`docs/zh-cn/architecture.md`](docs/zh-cn/architecture.md) — 架构设计 v5、SPI 契约、Redis 键/Lua 布局及六大系统不变量。
- [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md) — 完整多规模与微基准测试报告。
- [`AGENTS.md`](AGENTS.md) — 工程规范手册、ADR 与 SSOT 规则。

## 致谢

感谢 **[feapder](https://github.com/Boris-code/feapder)** 对本项目在设计上的启发，Anansi Spider 参考了其部分设计方式，包括 `AirSpider` 轻量上手体验、分布式任务/批次分层与结构化 Item 管线流。

## 许可证

本项目采用 [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）授权。
