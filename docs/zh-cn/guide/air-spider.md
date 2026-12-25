# 轻量爬虫 AirSpider

**模块：** `anansi`（零外部依赖） · **可运行示例：** [`examples/air_spider/main.go`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/air_spider/main.go)

`AirSpider` 是在 Go 1.27 中编写并运行单机爬虫最快的方式。`anansi.NewAirSpider` 开箱预置了纯内存 Mercator `MemoryFrontier`、调优后的 `HTTPDownloader`、预编译列式 `ItemBatchBuilder` 与默认 `ConsolePipeline`，在启动前完成参数校验，并在所有任务处理完毕后自动退出。

## 适用场景

- 本地脚本、快速原型与千万级以内的单机采集（搭配 `WithMemoryBloomDedup` 仅需约 `2.2 B/URL` 内存）。
- 希望零运维起步、无需部署 Redis 或数据库的任务——加上 `WithCheckpointDir` 即可获得崩溃安全的磁盘断点续爬。
- 未来计划平滑演进到 [分布式爬虫 Engine](distributed-spider.md)、[任务爬虫 TaskCoordinator](task-spider.md) 或 [批次爬虫 BatchCoordinator](batch-spider.md)，且不想重写任何解析代码。

## 最小可运行示例

实现 `anansi.Spider`（`Name`、`Seed`、`Register`），为输出结构体实现 `TableNamer`，通过 `scope.EmitRequest` 派生子请求，并通过 `scope.EmitItem[T]` 产出强类型数据：

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Quote struct {
	ID   string `anansi:"id,unique" json:"id"`
	Text string `anansi:"text,update" json:"text"`
	URL  string `anansi:"url" json:"url"`
}

func (Quote) TableName() string { return "quotes" }

type QuoteSpider struct{}

func (QuoteSpider) Name() string { return "quotes" }

func (QuoteSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(
		[]string{"https://example.com/quotes"},
		anansi.WithHandler("list"),
	)
}

func (QuoteSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := scope.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		return scope.EmitItem[Quote](Quote{
			ID:   resp.Request.ID,
			Text: string(resp.Body),
			URL:  resp.URL,
		})
	})
}

func main() {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		QuoteSpider{},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           10,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(pipe),
		anansi.WithCheckpointDir("./checkpoints"),
		anansi.WithShutdownTimeout(10*time.Second),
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

> [!NOTE]
> `NewAirSpider` 默认**关闭**跨 Ack 历史去重。请按需显式启用 `anansi.WithMemoryDedup()`（64 分片精确集合）或 `anansi.WithMemoryBloomDedup(expectedItems, fpRate)`（内存布隆过滤器）。

## 常用配置项

| 配置选项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `anansi.WithConcurrency(n)` | `16` | 从 `Frontier` 并发消费任务的 Worker 协程数 |
| `anansi.WithMemoryDedup()` | 关闭 | 64 分片内存精确去重（Ack 确认后写入 `MemorySetFilter`） |
| `anansi.WithMemoryBloomDedup(n, fp)` | 关闭 | 紧凑内存布隆过滤器（`0.001` 误判率下约 `2.2 B/URL`） |
| `anansi.WithRateLimit(rules...)` | 不限速 | 声明式 GCRA 速率 + 并发槽限速规则（`DefaultPolicyRule`、`DomainPolicyRule`） |
| `anansi.WithPipeline(ps...)` | `ConsolePipeline` | 一个或多个列式入库管线（`JSONLPipeline`、`CSVPipeline`、`ext/sql`、`ext/mongo`） |
| `anansi.WithCheckpointDir(dir)` | 关闭 | 原子写入磁盘检查点（`<dir>/checkpoint.json`），重启自动续爬 |
| `anansi.WithCheckpointInterval(d)` | `30s` | 运行期间定期保存检查点的时间间隔 |
| `anansi.WithMaxDepth(d)` | `0`（不限制） | 超过最大深度的子请求在入队 `Frontier` 前直接过滤 |
| `anansi.WithCrawlBudget(b)` | 不限制 | 按 `MaxRequests`、`MaxItems` 或 `MaxDuration` 优雅停机，保留未抓取队列 |
| `anansi.WithShutdownTimeout(d)` | `30s` | 二阶段优雅关停排水超时，保障在途解析、落盘与 Ack 收尾（不变量 6） |
| `anansi.WithDebug(opts)` | 关闭 | 单并发本地调试模式（强制 `Concurrency=1`，关闭去重与代理，默认输出到控制台） |

## 生命周期钩子与在线暂停恢复

任意 `Spider` 都可按需实现以下可选接口，无需改动 `NewAirSpider` 装配代码：

| 可选接口 | 方法签名 | 触发时机 |
| :--- | :--- | :--- |
| `anansi.LifecycleHooks` | `OnStart(ctx) error` / `OnEnd(ctx) error` | 种子注入前 / 二阶段优雅排水完成后 |
| `anansi.RequestModifier` | `ModifyRequest(ctx, req) error` | 进入中间件与下载器前（不占用并发槽） |
| `anansi.Validator` | `Validate(ctx, resp) error` | 下载完成后、路由至 `HandlerFunc` 之前 |
| `anansi.ExceptionHandler` | `OnException(ctx, req, resp, err) (*Request, error)` | 进入 `NackRetry` 重试前；可替换请求或改写处置策略 |
| `anansi.FailedHandler` | `OnFailed(ctx, req, resp, err) error` | 最终失败写入 `DeadLetterSink` 之前 |

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type HookedSpider struct {
	anansi.Spider
}

func (HookedSpider) OnStart(_ context.Context) error { return nil }
func (HookedSpider) OnEnd(_ context.Context) error   { return nil }

func (HookedSpider) ModifyRequest(_ context.Context, req *anansi.Request) error {
	req.Headers.Set("X-Crawl-Mode", "air")
	return nil
}

func (HookedSpider) Validate(_ context.Context, resp *anansi.Response) error {
	if resp.StatusCode == 404 {
		return anansi.ErrDrop
	}
	return nil
}

func (HookedSpider) OnException(_ context.Context, req *anansi.Request, _ *anansi.Response, err error) (*anansi.Request, error) {
	if errors.Is(err, anansi.ErrBlockedAddress) {
		return nil, anansi.Fatal(err)
	}
	return req, nil
}

func pauseWindow(ctx context.Context, eng *anansi.Engine) {
	eng.Pause()
	defer eng.Resume()
	snap := eng.Stats()
	fmt.Printf("paused=%v saved=%d p95=%s\n", eng.Paused(), snap.ItemsSaved, snap.DownloadLatencyP95)
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
	}
}
```

> [!TIP]
> 调用 `eng.Pause()` 会立即停止 Worker 拉取新 URL，同时让在途下载、解析与 `ItemBuffer` 落盘安全收尾；调用 `eng.Resume()` 即可无缝恢复。

## 下一步

- [分布式爬虫 Engine](distributed-spider.md) — 业务代码零改动，切换 Redis 或 SQL 多机集群
- [请求、表单与路由](request-response.md) — 使用 `MetaKey[T]` 传递强类型翻页状态并编排多级路由
- [去重与断点续爬](dedup-checkpoint.md) — 深入了解磁盘断点续爬、`CrawlBudget` 与 Ack 后去重
