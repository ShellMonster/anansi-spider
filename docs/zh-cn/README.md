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
    高性能分布式 <strong>Go 1.27</strong> 网络爬虫框架。核心接口（<code>package anansi</code>）零外部依赖，内置 Mercator 双层调度、两阶段 GCRA + TTL 并发槽限速、M:N 延迟提交屏障与列式批量入库管线。
  </p>
  <div class="anansi-hero-actions">
    <a class="anansi-btn anansi-btn-primary" href="#/zh-cn/guide/quickstart">快速上手 &rarr;</a>
    <a class="anansi-btn anansi-btn-secondary" href="#/zh-cn/reference/architecture">架构设计 v5</a>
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
    <div class="anansi-stat-label">核心模块</div>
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
    <div class="anansi-card-desc">安装 Go 1.27+，编写你的第一个 <code>AirSpider</code>，产出强类型数据并跑通内置自包含示例。</div>
  </a>
  <a class="anansi-card" href="#/zh-cn/reference/execution-modes">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="14" width="7" height="7" rx="1"></rect><rect x="3" y="14" width="7" height="7" rx="1"></rect></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">爬虫与运行模式</div>
    <div class="anansi-card-desc">从单机内存 <code>AirSpider</code> 平滑演进至分布式 Redis <code>Engine</code> 与 SQL 任务/批次协调器。</div>
  </a>
  <a class="anansi-card" href="#/zh-cn/guide/anti-bot-sessions">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"></path></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">反爬、会话与 TLS 指纹</div>
    <div class="anansi-card-desc">软封禁识别与退避、会话与代理池、TLS 指纹（<code>ext/tls</code>）、纯 Go JS 沙箱（<code>ext/js</code>）与隐身 Chromium（<code>ext/rod</code>）。</div>
  </a>
  <a class="anansi-card" href="#/zh-cn/guide/pipelines-storage">
    <div class="anansi-card-top">
      <span class="anansi-card-icon" aria-hidden="true">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="9" ry="3"></ellipse><path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3"></path><path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5"></path></svg>
      </span>
      <span class="anansi-card-arrow" aria-hidden="true">&rarr;</span>
    </div>
    <div class="anansi-card-title">数据入库与文件下载</div>
    <div class="anansi-card-desc">列式 <code>ItemBatch</code> 批量写入，默认幂等 Upsert，覆盖 PostgreSQL、MySQL、MongoDB、CSV 与 JSONL。</div>
  </a>
</div>

## 为什么选择 Anansi Spider？

- **零依赖 Go 1.27 核心**：核心包 `github.com/ShellMonster/anansi-spider/anansi`（根模块 `github.com/ShellMonster/anansi-spider`）仅依赖 Go 1.27 标准库（`encoding/json/v2`、`uuid.NewV7()`、`iter.Seq2`、泛型方法）。各类数据库、浏览器与指纹驱动拆分为 7 个独立的 `ext/*` 子模块（`ext/redis`、`ext/sql`、`ext/mongo`、`ext/tls`、`ext/rod`、`ext/selector`、`ext/js`），按需引入、互不拖累。
- **六大系统不变量**：并发槽仅包裹网络下载、Lua 原子校验租约令牌防止过期节点误提交、限速或软封禁退避不扣重试次数（`NackDefer`）、确认提交（Ack）后再写入去重池、内置数据库管线默认幂等 Upsert，以及两阶段优雅关停。
- **务实默认策略**：`robots.txt` 合规校验**默认关闭**（需通过 `WithRobotsGuard` 显式开启）。启用 `SafeDialer` 后，开箱拦截本地回环、内网私网段与云元数据 IP，避免 SSRF 风险。

## 四种运行模式

按业务规模从最轻量的模式起步，后续平滑升级而无需重写任何 `Handler`：

| 模式 | 入口 | 状态后端 | 适用场景 |
| :--- | :--- | :--- | :--- |
| [**AirSpider**](guide/air-spider.md) | `anansi.NewAirSpider` | 纯内存（可选 `WithCheckpointDir` 开启本地断点续爬） | 单机抓取、快速验证、轻量本地任务 |
| [**分布式 Engine**](guide/distributed-spider.md) | `anansi.NewEngine` | `ext/redis` 或 `ext/sql`（`Frontier`、`CooldownStore`）+ `BloomFilter`、`RateLimiter`、`ProxyPool`、`AccountPool` | 多节点水平扩展抓取，共享限速、域名冷却与去重 |
| [**TaskCoordinator**](guide/task-spider.md) | `anansi.NewTaskCoordinator` | `ext/sql`（`PostgresTaskStore` / `MySQLTaskStore`）+ `Frontier` | 持久化种子任务队列，支持 `lease_until` 宕机自动回收与 1:N 子请求追踪 |
| [**BatchCoordinator**](guide/batch-spider.md) | `anansi.NewBatchCoordinator` | `TaskStore` + `BatchStore` + `DistributedLock` | 周期性批次调度，支持 `batch_version` 版本防冲突推进与 ETA 进度统计 |

如果只需具备浏览器指纹与反爬能力的独立 HTTP 客户端，而不需要爬虫调度循环或队列，可直接使用 [`anansi.Client`](guide/client.md)。

## 实测性能基准摘要

大规模本地端到端抓取（**`10,001`** 唯一页、**`300k`** 链接、**`16`** 并发，取 3 次运行中位数），测试环境：Apple M5 Pro、`go1.27.3`、`colly v2.3.0`、`feapder 1.9.3`：

| 框架 | 有效抓取耗时 | 去重吞吐（页/秒） | 进程墙钟耗时 | 峰值 RSS（MiB） | CPU User + Sys | 原始请求页数 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`anansi-spider`** | **610.19 ms** | **16,390.0 QPS** | **618.46 ms** | **49.34 MiB** | **5.57 s** (4.55u + 1.02s) | 10,541 (17,212.0 raw QPS) |
| **`gocolly/colly/v2`** | 1,977.11 ms | 5,058.4 QPS | 2,017.22 ms | 3,817.52 MiB | 23.88 s (21.26u + 2.62s) | 24,658 (12,583.7 raw QPS) |
| <strong>Python `feapder 1.9.3`</strong>（active / full\*） | 10,613.72 ms / 11,050.57 ms | 942.3 / 905.0 QPS | 11,775.35 ms | 71.38 MiB | 13.06 s (11.34u + 1.72s) | 10,001 (942.3 raw QPS) |

- **冷启动与空闲内存**：冷启动 `6.29 ms`、空闲 RSS 仅 `11.98 MiB`（`MemoryBloomFilter` 容纳 100 万 URL 仅占 `2.09 MiB`，约 `2.2 B/URL`）。
- **列式批量入库热路径**：`BuildItemBatchAny` 处理 `100k` 条记录吞吐达 `32.00M items/s`，全程恒定 `8` 次堆分配。
- <strong>\*`feapder` 完成轮询</strong>：`feapder.AirSpider` 每 1 秒轮询一次任务结束状态（`tools.delay_time(1)`），因此表中同时列出有效抓取耗时与完整 `start()/join()` 耗时。
- 全规模（`500` / `2k` / `10k`）对比与微基准测试方法详见：[`benchmarks/RESULTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/benchmarks/RESULTS.md)。

## 开始阅读

1. [快速上手](guide/quickstart.md) — 安装 Go 1.27+，写出第一个 `AirSpider` 并运行内置自包含示例。
2. [轻量爬虫 AirSpider](guide/air-spider.md) 与 [运行模式与拓扑选型](/zh-cn/reference/execution-modes.md) — 从单机爬虫到 Redis 与 SQL 控制面集群的专题教程与选型矩阵。
3. [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md) — 全部 8 个模块、内置后端矩阵、预定义错误与工作区命令速查。
4. [架构设计 v5](/zh-cn/reference/architecture.md) — 端到端数据流、Redis 键与 Lua 脚本设计、架构决策与六大系统不变量。

## 本地预览与 GitHub Pages 部署

无需 Node/npm 构建流程，一条命令即可在本地启动 Docsify 文档站：

```bash
python3 -m http.server -d docs 3000
# 浏览器打开 http://localhost:3000
```

发布到 **GitHub Pages** 时，进入仓库 **Settings → Pages → Build and deployment**，将 **Source** 设为 **Deploy from a branch**，选择分支 <strong>`main`</strong> 与目录 <strong>`/docs`</strong> 即可自动生效。

## 致谢

特别感谢 <strong>[feapder](https://github.com/Boris-code/feapder)</strong>，其轻量的 `AirSpider` 开发体验、任务/批次分层调度以及结构化 Item 入库思路，为 Anansi Spider 的设计提供了宝贵启发。

> 工程规范与架构决策详见 [`AGENTS.md`](https://github.com/ShellMonster/anansi-spider/blob/main/AGENTS.md)；完整源码托管于 [GitHub](https://github.com/ShellMonster/anansi-spider)。
