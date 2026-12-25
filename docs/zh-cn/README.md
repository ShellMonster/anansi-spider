<div class="anansi-hero">
  <div class="anansi-badge">
    <span class="anansi-badge-dot" aria-hidden="true"></span>
    <span>Go 1.27 · 零依赖核心 · MITNC-1.0</span>
  </div>
  <div class="anansi-hero-head">
    <img src="assets/logo.svg" alt="Anansi Spider" class="anansi-hero-logo" width="42" height="42">
    <h1 class="anansi-hero-title">Anansi Spider</h1>
  </div>
  <p class="anansi-hero-subtitle">
    高性能分布式 <strong>Go 1.27</strong> 网络爬虫框架，基于零依赖核心 SPI（<code>package anansi</code>）、Mercator 双层调度、两阶段 GCRA + TTL 并发槽限速、M:N 延迟提交屏障与列式批量入库管线构建。
  </p>
  <div class="anansi-hero-actions">
    <a class="anansi-btn anansi-btn-primary" href="#/zh-cn/guide/quickstart">快速开始 &rarr;</a>
    <a class="anansi-btn anansi-btn-secondary" href="#/zh-cn/architecture">架构设计 v5</a>
  </div>
</div>

<div class="anansi-stats">
  <div class="anansi-stat">
    <div class="anansi-stat-value">16,390.0 QPS</div>
    <div class="anansi-stat-label">去重吞吐（页/秒）</div>
    <div class="anansi-stat-note">10,001 唯一页 · 16 并发</div>
  </div>
  <div class="anansi-stat">
    <div class="anansi-stat-value">49.34 MiB</div>
    <div class="anansi-stat-label">峰值 RSS</div>
    <div class="anansi-stat-note">比 Colly 低 77.4x</div>
  </div>
  <div class="anansi-stat">
    <div class="anansi-stat-value">0 外部依赖</div>
    <div class="anansi-stat-label">核心 SPI 模块</div>
    <div class="anansi-stat-note">纯 Go 1.27 标准库</div>
  </div>
  <div class="anansi-stat">
    <div class="anansi-stat-value">6.29 ms</div>
    <div class="anansi-stat-label">冷启动耗时</div>
    <div class="anansi-stat-note">11.98 MiB 空闲 RSS</div>
  </div>
</div>

<div class="anansi-cards">
  <a class="anansi-card" href="#/zh-cn/guide/quickstart">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"></polygon></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">快速上手</div>
    <div class="anansi-card-desc">安装 Go 1.27+，编写你的第一个 <code>AirSpider</code>，输出强类型数据并运行内置自包含示例。</div>
  </a>
  <a class="anansi-card" href="#/zh-cn/guide/spiders">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="14" width="7" height="7" rx="1"></rect><rect x="3" y="14" width="7" height="7" rx="1"></rect></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">运行模式与协调器</div>
    <div class="anansi-card-desc">从单机内存 <code>AirSpider</code> 平滑演进到分布式 Redis <code>Engine</code> 与 SQL 任务/批次协调器。</div>
  </a>
  <a class="anansi-card" href="#/zh-cn/guide/anti-bot-sessions">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"></path></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">反爬对抗与浏览器</div>
    <div class="anansi-card-desc">软封禁分类、会话与代理池、TLS 指纹（<code>ext/tls</code>）、纯 Go JS（<code>ext/js</code>）与隐身 Chromium（<code>ext/rod</code>）。</div>
  </a>
  <a class="anansi-card" href="#/zh-cn/guide/pipelines-storage">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"></ellipse><path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3"></path><path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5"></path></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">列式管线与持久化</div>
    <div class="anansi-card-desc">列式 <code>ItemBatch</code> 批量写入，默认幂等 Upsert，支持 PostgreSQL、MySQL、MongoDB、CSV 与 JSONL。</div>
  </a>
</div>

## 为什么选择 Anansi Spider？

- **零依赖 Go 1.27 核心**：核心包 `github.com/ShellMonster/anansi-spider/anansi`（根模块 `github.com/ShellMonster/anansi-spider`）仅依赖 Go 1.27 标准库（`encoding/json/v2`、`uuid.NewV7()`、`iter.Seq2`、泛型方法）。重型驱动全部解耦在 7 个独立 `ext/*` 子模块中（`ext/redis`、`ext/sql`、`ext/mongo`、`ext/tls`、`ext/rod`、`ext/selector`、`ext/js`）。
- **六大系统不变量**：作用域并发槽、Lua 原子围栏校验、保留失败预算的延迟退避（`NackDefer`）、Ack 后去重、幂等 Upsert 默认语义与两阶段优雅关停。
- **务实默认策略**：`robots.txt` 合规检查**默认严格关闭**（需通过 `WithRobotsGuard` 显式启用）。启用 `SafeDialer` 后，开箱拦截回环地址、私有网段与云元数据 IP。

## 四种运行模式

按业务规模选用最轻量的模式，后续平滑升级而无需重写任何 `Handler`：

| 模式 | 入口 | 状态后端 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **AirSpider** | `anansi.NewAirSpider` | 纯内存（可选 `WithCheckpointDir` 磁盘检查点） | 单机抓取、快速原型、轻量本地任务 |
| **分布式 Engine** | `anansi.NewEngine` | `ext/redis` 或 `ext/sql`（`Frontier`、`CooldownStore`）+ `BloomFilter`、`RateLimiter`、`ProxyPool`、`AccountPool` | 多节点水平扩展抓取，共享限速、冷却与去重 |
| **TaskCoordinator** | `anansi.NewTaskCoordinator` | `ext/sql`（`PostgresTaskStore` / `MySQLTaskStore`）+ `Frontier` | 持久化种子任务队列，支持 `lease_until` 崩溃回收与 1:N 扇出追踪 |
| **BatchCoordinator** | `anansi.NewBatchCoordinator` | `TaskStore` + `BatchStore` + `DistributedLock` | 周期性批次调度，支持 `batch_version` 围栏推进与 ETA 进度统计 |

如果只需浏览器级出站 HTTP 客户端而无需爬虫循环或 `Frontier`，可直接使用独立的 [`anansi.Client`](guide/client.md)。

## 实测性能基准摘要

大规模本地端到端抓取（**`10,001`** 唯一页、**`300k`** 链接、**`16`** 并发，3 次运行中位数），测试环境：Apple M5 Pro、`go1.27.3`、`colly v2.3.0`、`feapder 1.9.3`：

| 框架 | 有效抓取耗时 | 去重吞吐（页/秒） | 进程墙钟耗时 | 峰值 RSS（MiB） | CPU User + Sys | 原始请求页数 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`anansi-spider`** | **610.19 ms** | **16,390.0 QPS** | **618.46 ms** | **49.34 MiB** | **5.57 s** (4.55u + 1.02s) | 10,541 (17,212.0 raw QPS) |
| **`gocolly/colly/v2`** | 1,977.11 ms | 5,058.4 QPS | 2,017.22 ms | 3,817.52 MiB | 23.88 s (21.26u + 2.62s) | 24,658 (12,583.7 raw QPS) |
| <strong>Python `feapder 1.9.3`</strong>（active / full\*） | 10,613.72 ms / 11,050.57 ms | 942.3 / 905.0 QPS | 11,775.35 ms | 71.38 MiB | 13.06 s (11.34u + 1.72s) | 10,001 (942.3 raw QPS) |

- **冷启动与空闲 RSS**：冷启动 `6.29 ms`、空闲 RSS 仅 `11.98 MiB`（`MemoryBloomFilter` 存储 100 万 URL 仅占 `2.09 MiB` / `2.2 B/URL`）。
- **列式管线热路径**：`BuildItemBatchAny` 处理 `100k` 条记录吞吐达 `32.00M items/s`，全程恒定 `8` 次内存分配。
- <strong>\*`feapder` 完成轮询</strong>：`feapder.AirSpider` 以 1 秒周期轮询完成状态（`tools.delay_time(1)`），因此表中同时展示有效抓取耗时与完整 `start()/join()` 耗时。
- 全规模（`500` / `2k` / `10k`）与微基准测试方法论详见：[`benchmarks/RESULTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md)。

## 开始阅读

1. [快速上手](guide/quickstart.md) — 安装 Go 1.27+，编写你的第一个 `AirSpider` 并运行内置自包含示例。
2. [AirSpider、Engine 与协调器](guide/spiders.md) — 对比单机、分布式 Redis 与 SQL 控制面拓扑。
3. [架构设计 v5](architecture.md) — 数据流图、Redis 键/Lua 布局、ADR 决策与六大系统不变量。
4. [生产级实践示例](recipes.md) — 覆盖 `Client`、反爬、`ext/rod`、`ext/selector`、SQL/Mongo/Redis 与 Day-2 运维的可复用配置。

## 本地预览与 GitHub Pages 部署

无需 Node/npm 构建步骤，直接本地启动 Docsify 文档站：

```bash
python3 -m http.server -d docs 3000
# 浏览器打开 http://localhost:3000
```

发布到 **GitHub Pages** 时，在仓库中打开 **Settings → Pages → Build and deployment**，将 **Source** 设为 **Deploy from a branch**，分支选择 <strong>`main`</strong>、目录选择 <strong>`/docs`</strong> 即可。

## 致谢

特别感谢 <strong>[feapder](https://github.com/Boris-code/feapder)</strong>，其 `AirSpider` 轻量上手体验、分布式任务/批次分层与结构化 Item 管线流等设计为 Anansi Spider 提供了重要启发。

> 工程规范手册与 ADR 见 [`AGENTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/AGENTS.md)；完整源码托管在 [GitHub](https://github.com/ShellMonster/anansi-spider)。
