# 快速上手

使用 <strong>Go 1.27+</strong>，两分钟内运行你的第一个 Anansi Spider 爬虫。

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
go get github.com/ShellMonster/anansi-spider/ext/js        # 纯 Go 零 CGO 沙箱 JS 执行器（sobek）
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

## POST JSON / 表单提交与强类型 `Response.JSON[T]`

真实业务接口通常需要 `POST` JSON 请求体、URL 编码表单、自定义请求头以及按请求配置的超时与重试预算。`anansi.NewRequest` 支持 `WithMethod`、`WithBody`、`WithHeader`/`WithHeaders`、`WithTimeout` 与 `WithMaxRetries`，并可通过 `resp.JSON[T]()` 借助 Go 1.27 `encoding/json/v2` 直接解码结构化响应：

```go
package main

import (
	"context"
	json "encoding/json/v2"
	"iter"
	"net/http"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type SearchHit struct {
	SKU   string  `anansi:"sku,unique"`
	Title string  `anansi:"title,update"`
	Price float64 `anansi:"price,update"`
}

func (SearchHit) TableName() string { return "search_hits" }

type searchAPIResp struct {
	Items []struct {
		SKU   string  `json:"sku"`
		Title string  `json:"title"`
		Price float64 `json:"price"`
	} `json:"items"`
}

type SearchSpider struct {
	apiToken string
}

func (SearchSpider) Name() string { return "search-api" }

func (s SearchSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	jsonBody, err := json.Marshal(map[string]any{
		"query": "mechanical keyboard",
		"page":  1,
		"limit": 20,
	}, anansi.JSONMarshalOptions())
	if err != nil {
		return func(yield func(*anansi.Request, error) bool) {
			yield(nil, err)
		}
	}

	headers := http.Header{
		"Content-Type":    []string{"application/json"},
		"Accept":          []string{"application/json"},
		"X-Client-Locale": []string{"en-US"},
	}

	jsonReq := anansi.NewRequest(
		"https://api.example.com/v1/search",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeaders(headers),
		anansi.WithHeader("Authorization", "Bearer "+s.apiToken),
		anansi.WithBody(jsonBody),
		anansi.WithTimeout(12*time.Second),
		anansi.WithMaxRetries(3),
		anansi.WithHandler("search_json"),
	)

	form := url.Values{
		"category": []string{"accessories"},
		"sort":     []string{"newest"},
	}
	formReq := anansi.NewRequest(
		"https://api.example.com/v1/filter",
		anansi.WithMethod(http.MethodPost),
		anansi.WithHeader("Content-Type", "application/x-www-form-urlencoded"),
		anansi.WithBody([]byte(form.Encode())),
		anansi.WithTimeout(10*time.Second),
		anansi.WithMaxRetries(2),
		anansi.WithHandler("search_json"),
	)

	return anansi.SeedRequests(jsonReq, formReq)
}

func (SearchSpider) Register(r *anansi.Router) {
	r.Handle("search_json", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		resp.SetMaxJSONBytes(4 << 20)
		payload, err := resp.JSON[searchAPIResp]()
		if err != nil {
			return err
		}
		for _, item := range payload.Items {
			if err := scope.EmitItem[SearchHit](SearchHit{
				SKU:   item.SKU,
				Title: item.Title,
				Price: item.Price,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}
```

### 使用 `anansi.Client` 快速发起 POST JSON 与表单请求

在爬虫循环之外发起一次性接口调用时，`anansi.Client` 提供便捷方法（`PostJSON`、`PostForm`）以及按次生效的 `CallHeader`、`CallTimeout` 选项：

```go
package main

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type apiResult struct {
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

	// 1. 提交 JSON 请求体并设置自定义请求头与单次超时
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
	res, err := resp.JSON[apiResult]()
	_ = resp.Close()
	if err != nil {
		return err
	}

	// 2. 提交 application/x-www-form-urlencoded 表单请求体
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

## 运行内置自包含示例

仓库内置 **12 个可直接运行的实战示例**，涵盖 `examples/*`（7 个零外部依赖、自带本地测试服务的示例）与 `examples/ext/*`（5 个扩展模块示例）：

```bash
# 单机 AirSpider 并将列式结果写入 JSONL
go run ./examples/air_spider

# 独立 anansi.Client（集成 SafeDialer、IdentityMiddleware、SoftBlock 与 SessionPool）
go run ./examples/standalone_client

# 控制面 BatchCoordinator + 数据面 Engine（同时输出 CSV 与 JSONL）
go run ./examples/control_plane_pipeline
```

全部 12 个示例的运行命令与源码索引见 [实战示例总览](examples.md)，或直接浏览 [`examples/`](https://github.com/ShellMonster/anansi-spider/tree/main/examples)。

## 下一步

- 浏览全部 12 个核心与扩展模块可运行示例：[实战示例总览](examples.md)
- 从单机平滑扩展至分布式集群：[AirSpider、Engine 与协调器](spiders.md)
- 掌握泛型元数据、流式响应体与 `Scope`：[Request、Response 与路由](request-response.md)
- 在爬虫循环之外复用下载器栈：[独立 HTTP 客户端](client.md)
