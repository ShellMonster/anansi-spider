# 快速上手

使用 **Go 1.27+**，两分钟内运行你的第一个 Anansi Spider 爬虫。

## 安装

核心包 `package anansi`（`github.com/ShellMonster/anansi-spider/anansi`）保持**零外部依赖**，按需引入独立的 `ext/*` 扩展子模块即可：

```bash
# 核心运行时（纯 Go 1.27 标准库）
go get github.com/ShellMonster/anansi-spider

# 可选扩展子模块
go get github.com/ShellMonster/anansi-spider/ext/redis     # 分布式 Frontier、Bloom、限速器、代理/账号池
go get github.com/ShellMonster/anansi-spider/ext/sql       # PostgreSQL (pgx/v5) 与 MySQL 管线 + 控制面存储
go get github.com/ShellMonster/anansi-spider/ext/mongo     # MongoDB v2 分块 BulkWrite 管线
go get github.com/ShellMonster/anansi-spider/ext/tls       # 浏览器 TLS/HTTP2/HTTP3 指纹模拟
go get github.com/ShellMonster/anansi-spider/ext/rod       # 池化无头 Chromium 渲染下载器
go get github.com/ShellMonster/anansi-spider/ext/selector  # 多字符集 CSS、XPath、JSON、正则、JSON-LD、Markdown
```

## 最小 `AirSpider` 示例

实现 `anansi.Spider` 接口（`Name`、`Seed`、`Register`），定义实现 `TableNamer` 的结构化数据模型，并通过 `anansi.NewAirSpider` 启动：

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Article struct {
	ID    int64  `anansi:"id,unique"`
	Title string `anansi:"title,update"`
	URL   string `anansi:"url"`
}

func (Article) TableName() string { return "articles" }

type ArticleSpider struct{}

func (ArticleSpider) Name() string { return "articles" }

func (ArticleSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs(
		[]string{"https://example.com/articles"},
		anansi.WithHandler("list"),
	)
}

func (ArticleSpider) Register(r *anansi.Router) {
	r.Handle("list", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		for _, link := range anansi.ExtractLinks(resp) {
			if err := s.EmitRequest(anansi.NewRequest(link, anansi.WithHandler("detail"))); err != nil {
				return err
			}
		}
		return nil
	})

	r.Handle("detail", func(_ context.Context, s *anansi.Scope, resp *anansi.Response) error {
		return s.EmitItem[Article](Article{
			ID:    1,
			Title: resp.Request.URL,
			URL:   resp.URL,
		})
	})
}

func main() {
	pipe := anansi.NewJSONLPipeline("./out")
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		ArticleSpider{},
		anansi.WithConcurrency(8),
		anansi.WithMemoryDedup(),
		anansi.WithRateLimit(anansi.DefaultPolicyRule(anansi.RateRule{
			Rate:           10,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(pipe),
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

### 需要了解的关键默认行为

- **Ack 后去重**：历史去重按需启用（`WithMemoryDedup()`、`WithMemoryBloomDedup(...)` 或 `WithFilter(...)`），且严格在 `Frontier.AckBatch` **成功之后**才写入 `Filter`（不变量 4）。
- **`robots.txt` 默认关闭**：除非显式传入 `anansi.WithRobotsGuard(...)`，否则框架不会发送任何 `/robots.txt` 请求。
- **两阶段优雅关停**：取消 `ctx` 或调用 `eng.Stop()` 会立即停止拉取新请求，并在 `ShutdownTimeout` 窗口内等待在途解析、数据刷盘与 Ack 安全收尾。

## 运行内置自包含示例

仓库内置三个零外部依赖示例（各自在进程内拉起本地 HTTP 测试服务）：

```bash
# 单机 AirSpider 并将列式结果写入 JSONL
go run ./examples/air_spider

# 独立 anansi.Client（集成 SafeDialer、IdentityMiddleware、SoftBlock 与 SessionPool）
go run ./examples/standalone_client

# 控制面 BatchCoordinator + 数据面 Engine（同时输出 CSV 与 JSONL）
go run ./examples/control_plane_pipeline
```

完整源码见 [`examples/`](https://github.com/ShellMonster/anansi-spider/tree/main/examples)。

## 下一步

- 从单机平滑扩展至分布式集群：[AirSpider、Engine 与协调器](spiders.md)
- 掌握泛型元数据、流式响应体与 `Scope`：[Request、Response 与路由](request-response.md)
- 在爬虫循环之外复用下载器栈：[独立 HTTP 客户端](client.md)
