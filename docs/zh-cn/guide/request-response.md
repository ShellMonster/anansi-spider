# Request、Response 与路由

Anansi Spider 采用 Go 1.27 泛型方法、拉取式 `iter.Seq2` 种子迭代器、标准 `net/http.Header`，以及显式传入 `ctx` 与 `*anansi.Scope` 参数（严禁在结构体中保存 `context.Context`——ADR-05）。

## 构造请求与类型安全元数据

`anansi.NewRequest` 会为每条请求分配按时间有序的 RFC 9562 `uuid.NewV7()` ID，并支持函数式选项（`WithMethod`、`WithHandler`、`WithPriority`、`WithBucketKey`、`WithHeaders`、`WithBody`、`WithBodyMode`、`WithFilterRepeat`、`WithMaxRetries`、`WithTimeout`、`WithRender`）。

- **优先级（Priority）**：数值越小越优先执行（例如 `0` 优先于 `10`）。
- **类型安全 `MetaKey[T]`**：经由 `WireEnvelope` JSON 编解码往返于本地检查点与 Redis `Frontier`，全程保持强类型安全。
- **规范化指纹（`fp1:`）**：`req.Fingerprint()` 计算 `"fp1:" + sha256(method + canonicalURL + sha256(body))`（规范化小写协议与主机名、剥离默认端口与 Fragment、排序 Query 参数），对干净的 HTTP(S) URL 走零分配快路径。

```go
package main

import (
	"context"
	"iter"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

var pageMetaKey = anansi.NewMetaKey[int]("page_num")

func buildSeedRequests(_ context.Context) iter.Seq2[*anansi.Request, error] {
	req := anansi.NewRequest(
		"https://example.com/api/items?page=1",
		anansi.WithHandler("api"),
		anansi.WithPriority(-5),
		anansi.WithTimeout(15*time.Second),
		anansi.WithFilterRepeat(true),
	)
	_ = req.SetMeta[int](pageMetaKey, 1)

	return anansi.SeedRequests(req)
}
```

如果只是普通 URL 列表，直接使用 `anansi.SeedURLs(urls, anansi.WithHandler("list"))` 即可。

## 处理 `Response`

`Response` 携带 `StatusCode`、`URL`（重定向后的最终地址）、`Headers`、`Body`、`BodyStream`、`Elapsed`、`EgressIP`、`TargetIP` 与 `FromCache`。

- **缓冲 JSON 解码**：`resp.JSON[T]()` 使用 Go 1.27 `encoding/json/v2` 与共享 `anansi.JSONUnmarshalOptions()` 解码。可通过 `resp.SetMaxJSONBytes(limit)` 限制单响应最大 JSON 字节数（默认 `16 MiB`）。
- **流式响应体（`BodyStream`）**：抓取大文件或媒体资源时传入 `anansi.WithBodyMode(anansi.BodyStream)`，下载器将跳过内存整包缓冲并暴露 `resp.BodyStream`（务必 `defer resp.Close()`），可直接对接 `FSBlobStore.PutStream`。
- **零依赖辅助方法**：`resp.Text()`、`resp.Bytes()`、`anansi.ExtractLinks(resp)`、`anansi.ExtractAttrValues(resp, "img", "src")`、`anansi.ResolveURL(resp, href)`、`anansi.RegexFindFirst/All/Submatch`。

## `Router`、`Scope` 与延迟提交语义

通过 `r.Handle("detail", fn)` 在 `*anansi.Router` 上注册命名处理器。在 `HandlerFunc(ctx, scope, resp)` 中，`*anansi.Scope` 依托 `CommitBarrier` 协调 M:N 延迟 Ack（ADR-06）：

| 方法 | 行为说明 |
| :--- | :--- |
| `scope.EmitRequest(req)` | 发送子请求（自动继承 `parentDepth + 1`）；父请求 Ack 会等待子请求成功入队 |
| `scope.EmitItem[T](item)` | 缓冲强类型列式记录（`OpSave`）；父请求 Ack 会等待 `Pipeline.WriteBatch` 提交成功 |
| `scope.EmitUpdateItem[T](item, cols...)` | 发射局部更新记录（`OpUpdate`），仅更新 `cols`（或标记 `update` 的字段） |
| `scope.Fetch(ctx, req)` | 不经 `Frontier` 直接同步发起子请求（仍严格执行 `RobotsGuard` 与并发槽隔离） |
| `scope.AfterItems(fn)` / `scope.AfterRequests(fn)` | 注册仅在数据或子请求持久化提交后触发的回调 |

```go
package main

import (
	"context"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type Product struct {
	ID    int64   `anansi:"id,unique"`
	Price float64 `anansi:"price,update"`
}

func (Product) TableName() string { return "products" }

type apiResp struct {
	ID    int64   `json:"id"`
	Price float64 `json:"price"`
	Next  string  `json:"next"`
}

func registerRoutes(r *anansi.Router) {
	pageKey := anansi.NewMetaKey[int]("page_num")

	r.Handle("api", func(ctx context.Context, s *anansi.Scope, resp *anansi.Response) error {
		resp.SetMaxJSONBytes(4 << 20)
		data, err := resp.JSON[apiResp]()
		if err != nil {
			return err
		}
		if page, ok := resp.Request.Meta[int](pageKey); ok && page < 10 && data.Next != "" {
			nextReq := anansi.NewRequest(data.Next, anansi.WithHandler("api"))
			_ = nextReq.SetMeta[int](pageKey, page+1)
			if err := s.EmitRequest(nextReq); err != nil {
				return err
			}
		}
		return s.EmitUpdateItem[Product](Product{ID: data.ID, Price: data.Price}, "price")
	})
}
```

## 可选 Spider 钩子与中间件链

按需在 `Spider` 结构体上实现以下可选接口：

- **`LifecycleHooks`**：`OnStart(ctx)` 在播种和启动 Worker 前执行；`OnEnd(ctx)` 在阶段二排空完成后执行。
- **`RequestModifier`**：`ModifyRequest(ctx, req)` 在并发槽**之外**修改本次尝试克隆出的请求副本（不变量 1）。返回错误时按正常错误处理路径流转（`ErrDrop`、`Fatal`、重试）。
- **`Validator`**：`Validate(ctx, req, resp)` 在释放下载并发槽之后、调用 `EgressPlanner.ObserveOutcome` **之前**执行，因此返回 `anansi.SoftBlock(...)` 能及时惩罚受损代理与限速桶。
- **`ExceptionHandler` / `FailedHandler`**：分别观测可重试异常与最终死信失败（不可变的请求 ID 与指纹会在回调前先做快照）。
- **中间件（`anansi.WithMiddleware(...)`）**：按注册顺序包裹 `Downloader.Download`，作用于 `Request.CloneForAttempt()` 副本（内置 `AllowedHostsMiddleware`、`BreakerMiddleware`、`IdentityMiddleware`、`ConditionalFetchMiddleware`、`ResponseClassifierMiddleware`、`BeforeRequest`、`DefaultHeadersMiddleware`、`SetHeadersMiddleware`、`HeaderFuncMiddleware`、`MemoryResponseCacheMiddleware`）。

## 错误处置原语

| 返回值 | Engine 动作 |
| :--- | :--- |
| `anansi.ErrDrop` | 静默丢弃，不重试也不进入死信队列 |
| `anansi.Fatal(err)` | 不重试，立即转入死信队列 |
| `anansi.Retry(err, anansi.WithRetryAfter(d))` | 按显式退避延迟 `d` 重试 |
| `anansi.SoftBlock(reason, opts...)` | 触发重试，并联动 AIMD 降速、代理惩罚与会话淘汰 |
