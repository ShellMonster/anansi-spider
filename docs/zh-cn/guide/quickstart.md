# 快速上手

**模块：** `github.com/ShellMonster/anansi-spider/anansi` · **GoDoc：** [pkg.go.dev](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/anansi)

借助 **Go 1.27+**，两分钟内跑通你的第一个 Anansi Spider 爬虫。

> [!IMPORTANT]
> **需要 Go 1.27+**（使用标准库 `encoding/json/v2`、`uuid.NewV7()` 与泛型方法）。**`robots.txt` 默认严格关闭**——除非显式传入 `anansi.WithRobotsGuard(...)`，否则框架不会发起任何 `/robots.txt` 请求。

## 安装

核心包 `package anansi` 保持**零外部依赖**，按需安装独立的 `ext/*` 扩展子模块即可：

```bash
# 核心运行时（纯 Go 1.27 标准库）
go get github.com/ShellMonster/anansi-spider

# 分布式 Frontier、Bloom、限速器与代理/账号池
go get github.com/ShellMonster/anansi-spider/ext/redis

# PostgreSQL (pgx/v5) 与 MySQL 列式管线及控制面存储
go get github.com/ShellMonster/anansi-spider/ext/sql

# MongoDB v2 分块 BulkWrite 列式管线
go get github.com/ShellMonster/anansi-spider/ext/mongo

# 浏览器 TLS / HTTP/2 / HTTP/3 指纹模拟
go get github.com/ShellMonster/anansi-spider/ext/tls

# 池化无头 Chromium 渲染下载器
go get github.com/ShellMonster/anansi-spider/ext/rod

# 多字符集 CSS、XPath、JSON、正则、JSON-LD 与 Markdown
go get github.com/ShellMonster/anansi-spider/ext/selector

# 纯 Go 零 CGO 沙箱 JS 执行器（sobek）
go get github.com/ShellMonster/anansi-spider/ext/js
```

> [!NOTE]
> 所有 `ext/*` 子模块均与根模块保持统一版本发布（如 `v0.1.0` 与 `ext/<name>/v0.1.0`）。完整模块能力矩阵见 [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md)。

## 最小 `AirSpider` 示例

实现 `anansi.Spider`（`Name`、`Seed`、`Register`），为数据模型实现 `TableNamer`，再通过 `anansi.NewAirSpider` 启动即可：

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

- **Ack 后去重**：历史去重按需开启（`WithMemoryDedup()`、`WithMemoryBloomDedup(...)` 或 `WithFilter(...)`），且严格在 `Frontier.AckBatch` **成功之后**才写入去重池（不变量 4），避免失败请求被误判为已抓取。
- **两阶段优雅关停**：取消 `ctx` 或调用 `eng.Stop()` 后会立刻停止拉取新请求，并在 `ShutdownTimeout` 时间内安全排空在途解析、批量落盘与 Ack（不变量 6）。

## POST JSON 与 `Response.JSON[T]`

使用 `WithMethod`、`WithHeader`、`WithBody` 与 `WithTimeout` 构造 `POST` 请求，并用 `resp.JSON[T]()` 解析结构化响应（单次独立调用可直接使用 `client.PostJSON` / `client.PostForm`）：

```go
package main

import (
	"context"
	json "encoding/json/v2"
	"net/http"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type apiResp struct {
	OK    bool   `json:"ok"`
	Token string `json:"token"`
}

func newSearchPostRequest(apiToken string) (*anansi.Request, error) {
	body, err := json.Marshal(map[string]any{"query": "anansi", "page": 1}, anansi.JSONMarshalOptions())
	if err != nil {
		return nil, err
	}
	return anansi.NewRequest(
		"https://api.example.com/v1/search",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeader("Content-Type", "application/json"),
		anansi.WithHeader("Authorization", "Bearer "+apiToken),
		anansi.WithBody(body),
		anansi.WithTimeout(12*time.Second),
		anansi.WithHandler("search_json"),
	), nil
}

func decodeAPIResp(_ context.Context, resp *anansi.Response) (apiResp, error) {
	resp.SetMaxJSONBytes(4 << 20)
	return resp.JSON[apiResp]()
}
```

<details class="anansi-fold">
<summary>展开独立 <code>anansi.Client</code> 的 PostJSON 与 PostForm 完整示例</summary>

```go
package main

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type sessionResult struct {
	OK    bool   `json:"ok"`
	Token string `json:"token"`
}

func submitForms(ctx context.Context) error {
	client, err := anansi.NewClient(
		anansi.WithClientTimeout(10*time.Second),
		anansi.WithClientMaxRetries(2),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	resp, err := client.PostJSON(
		ctx,
		"https://api.example.com/v1/session",
		map[string]any{"region": "us-east", "version": 2},
		anansi.CallHeader("X-Trace-ID", "quickstart-01"),
		anansi.CallTimeout(8*time.Second),
	)
	if err != nil {
		return err
	}
	res, err := resp.JSON[sessionResult]()
	_ = resp.Close()
	if err != nil {
		return err
	}

	form := url.Values{"token": []string{res.Token}, "action": []string{"refresh"}}
	formResp, err := client.PostForm(ctx, "https://api.example.com/v1/refresh", form)
	if err != nil {
		return err
	}
	defer formResp.Close()

	fmt.Printf("status=%d ok=%v\n", formResp.StatusCode, res.OK)
	return nil
}
```

</details>

更多强类型 `MetaKey[T]` 多级翻页技巧见 [请求、表单与路由](request-response.md)，完整独立客户端用法见 [独立 HTTP 客户端](client.md) 及 [`examples/standalone_client`](https://github.com/ShellMonster/anansi-spider/blob/main/examples/standalone_client/main.go)。

## 运行内置自包含示例

仓库自带 **12 个开箱即跑的实战示例**，涵盖零依赖 `examples/*`（7 个内置本地测试服务的示例）与 `examples/ext/*`（5 个扩展模块示例）：

```bash
# 单机 AirSpider 并输出列式 JSONL
go run ./examples/air_spider

# 独立 Client（SafeDialer、IdentityMiddleware 与 SoftBlock）
go run ./examples/standalone_client

# 控制面 BatchCoordinator + 数据面 Engine
go run ./examples/control_plane_pipeline
```

## 下一步

- [实战示例](examples.md) — 浏览全部 12 个可运行示例与单文件自包含模板
- [轻量爬虫 AirSpider](air-spider.md) 与 [分布式爬虫 Engine](distributed-spider.md) — 从 `AirSpider` 平滑扩展至分布式 Redis `Engine` 与 SQL 协调器的专题教程
- [请求、表单与路由](request-response.md) — 掌握强类型 `MetaKey[T]`、`BodyStream`、`Scope` 与错误钩子
