# 运维、CLI 与测试

**模块：** `anansi`、`cmd/anansi`、`testkit` · **GoDoc：** [testkit](https://pkg.go.dev/github.com/ShellMonster/anansi-spider/testkit)

Anansi Spider 内置生产级运行时控制、无锁延迟直方图指标、只读运维 HTTP 接口、面向死信/断点文件/VCR 的命令行工具、确定性接口一致性与 VCR 测试套件，以及混沌长稳压测工具。

## 暂停恢复、健康监控与 Admin HTTP

- **在线暂停与恢复**：`eng.Pause()` 立即停止 `Frontier.PopBatch` 拉取新任务，同时让在途下载、解析、落盘与 Ack 安全收尾；`eng.Resume()` 恢复抓取并重置 `HealthMonitor` 停滞检测计时；`eng.Paused()` 查询当前状态。
- **无锁延迟直方图**：`eng.Stats()` 返回 `StatsSnapshot`，提供下载、落盘与死信计数以及零分配 32 桶对数延迟直方图（`DownloadLatencyP50`、`DownloadLatencyP95`、`DownloadLatencyP99`、`LatencyBuckets`）。
- **`HealthMonitor` 与 `Notifier`**：定时巡检失败率、死信告警阈值与队列停滞窗口（暂停期间自动抑制误报），支持通过 `WebhookNotifier`、`FeishuNotifier`、`DingTalkNotifier`、`WeComNotifier` 与 `RateLimitedNotifier` 推送告警。
- **只读 `NewAdminHandler`**：零外部依赖的只读（仅允许 `GET`/`HEAD`）`http.Handler`，暴露 `/healthz`、`/stats`、`/batch` 与 Prometheus `/metrics` 端点，支持常量时间比对的 Bearer Token 鉴权（`WithAdminBearerToken`）。

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func runWithOpsControls(ctx context.Context, spider anansi.Spider, pipe anansi.Pipeline) error {
	notifier := anansi.RateLimitedNotifier(
		anansi.WebhookNotifier("https://hooks.example.com/alerts", nil),
		5*time.Minute,
	)

	eng, err := anansi.NewAirSpider(
		spider,
		anansi.WithPipeline(pipe),
		anansi.WithNotifier(notifier),
		anansi.WithHealthMonitor(anansi.HealthMonitorConfig{
			Spider:           spider.Name(),
			CheckInterval:    30 * time.Second,
			MinSamples:       50,
			MaxFailureRate:   0.25,
			MaxDeadLetters:   100,
			StagnationWindow: 5 * time.Minute,
		}),
	)
	if err != nil {
		return err
	}
	defer eng.Close()

	// 暴露只读 /healthz、/stats、/batch 与 Prometheus /metrics 端点
	admin := anansi.NewAdminHandler(
		anansi.WithAdminEngine(eng),
		anansi.WithAdminBearerToken(os.Getenv("ANANSI_ADMIN_TOKEN")),
	)
	adminSrv := &http.Server{
		Addr:              "127.0.0.1:9090",
		Handler:           admin,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = adminSrv.ListenAndServe()
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = adminSrv.Shutdown(shutCtx)
	}()

	// 示例：在 Engine 运行期间执行在线暂停与恢复维护窗口
	go func() {
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			eng.Pause()
			snap := eng.Stats()
			fmt.Printf("paused=%v items=%d dlq=%d p95=%s\n",
				eng.Paused(), snap.ItemsSaved, snap.DeadLetters, snap.DownloadLatencyP95)
			eng.Resume()
		}
	}()

	return eng.Start(ctx)
}
```

使用 `curl` 抓取 Prometheus 指标或查看运行时 JSON 统计：

```bash
curl -H "Authorization: Bearer $ANANSI_ADMIN_TOKEN" http://127.0.0.1:9090/metrics
curl -H "Authorization: Bearer $ANANSI_ADMIN_TOKEN" http://127.0.0.1:9090/stats
```

## CLI（`cmd/anansi`）运维工作流

使用 `cmd/anansi` 检查死信文件、本地断点文件或 VCR 磁带（所有 URL 输出自动经 `RedactURL` 脱敏），并在故障恢复时安全重放失败请求：

```bash
# 0. 查看 CLI 版本与 Go 运行时
go run ./cmd/anansi version

# 1. 检查 DLQ 文件、磁盘断点文件或 testkit VCR 磁带
go run ./cmd/anansi inspect -file ./deadletters.jsonl -kind dlq -limit 10
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind checkpoint -limit 10

# 2. 按规范化 fp1: 指纹做只读校验与去重预演
go run ./cmd/anansi replay -input ./deadletters.jsonl -validate-only

# 3. 按爬虫名过滤、重新分配 UUIDv7 请求 ID，并导出 WireEnvelope 重放批次
go run ./cmd/anansi replay \
  -input ./deadletters.jsonl \
  -spider catalog \
  -dedup \
  -reset-id \
  -wire \
  -output ./replay.wire.jsonl

# 4. 通过 AirSpider 执行已校验的重放请求
go run ./cmd/anansi replay \
  -input ./replay.wire.jsonl \
  -execute \
  -out-dir ./replay-out \
  -concurrency 4 \
  -timeout 2m \
  -log-level info
```

## 测试、VCR 与混沌长稳压测

- **核心接口（SPI）一致性测试套件（`testkit`）**：调用 `RunFrontierConformance`、`RunFilterConformance`、`RunRateLimiterConformance`、`RunProxyPoolConformance`、`RunAccountPoolConformance`、`RunDownloaderSecurityConformance`、`RunPipelineConformance`、`RunTaskStoreConformance` 与 `RunBatchStoreConformance` 一键验证自定义后端实现。
- **混沌与故障注入（`testkit`）**：内置 `NewChaosServer(t)`、`FaultyFrontier`、`FaultyDownloader`、`FaultyFilter`、`FaultyPipeline` 与 `AssertNoGoroutineLeak` 协程泄漏检测。
- **SSOT 脱敏 VCR 录制回放（`testkit.OpenCassette`）**：用 `VCRRecord` / `VCRRecordMissing` 录制一次响应样本，之后在 CI 中严格以 `testkit.VCRReplayOnly` 离线回放（未录制的 URL 会立即返回 `testkit.ErrVCRMiss`）。

<details class="anansi-fold">
<summary>展开完整 <code>testkit</code> VCR 录制/回放单元测试（130 行）</summary>

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

type CatalogEntry struct {
	SKU   string `anansi:"sku,unique"`
	Title string `anansi:"title,update"`
}

func (CatalogEntry) TableName() string { return "catalog_entries" }

type vcrCatalogSpider struct {
	targetURL string
}

func (vcrCatalogSpider) Name() string { return "vcr-catalog" }

func (s vcrCatalogSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return anansi.SeedURLs([]string{s.targetURL}, anansi.WithHandler("item"))
}

func (vcrCatalogSpider) Register(r *anansi.Router) {
	r.Handle("item", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		var body struct {
			SKU   string `json:"sku"`
			Title string `json:"title"`
		}
		var err error
		body, err = resp.JSON[struct {
			SKU   string `json:"sku"`
			Title string `json:"title"`
		}]()
		if err != nil {
			return err
		}
		return scope.EmitItem[CatalogEntry](CatalogEntry{
			SKU:   body.SKU,
			Title: body.Title,
		})
	})
}

func TestCatalogSpiderVCRRecordAndReplay(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	cassettePath := filepath.Join(t.TempDir(), "catalog.vcr.jsonl")

	// 阶段一：针对本地测试上游服务录制一次响应夹具
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"sku":"SKU-42","title":"Deterministic VCR Widget"}`)
	}))
	targetURL := srv.URL + "/items/SKU-42"

	recCassette, err := testkit.OpenCassette(cassettePath, testkit.VCRRecord)
	if err != nil {
		t.Fatalf("open record cassette: %v", err)
	}
	baseDL := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	recDL := recCassette.Downloader(baseDL)

	recResp, err := recDL.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(targetURL),
	})
	if err != nil {
		t.Fatalf("record download: %v", err)
	}
	_ = recResp.Close()
	_ = baseDL.Close()
	if err := recCassette.Close(); err != nil {
		t.Fatalf("close record cassette: %v", err)
	}
	srv.Close() // 关闭上游服务，确保后续完全离线

	// 阶段二：在 AirSpider Engine 中严格以 VCRReplayOnly 离线回放
	replayCassette, err := testkit.OpenCassette(cassettePath, testkit.VCRReplayOnly)
	if err != nil {
		t.Fatalf("open replay cassette: %v", err)
	}
	defer replayCassette.Close()

	outDir := t.TempDir()
	pipe := anansi.NewJSONLPipeline(outDir)
	defer pipe.Close()

	eng, err := anansi.NewAirSpider(
		vcrCatalogSpider{targetURL: targetURL},
		anansi.WithDownloader(replayCassette.Downloader(nil)),
		anansi.WithConcurrency(2),
		anansi.WithPollInterval(10*time.Millisecond),
		anansi.WithPipeline(pipe),
	)
	if err != nil {
		t.Fatalf("new air spider: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("replay crawl failed: %v", err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatalf("close pipeline: %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(outDir, "catalog_entries.jsonl"))
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !strings.Contains(string(raw), "SKU-42") {
		t.Fatalf("expected SKU-42 in output, got: %s", string(raw))
	}

	testkit.AssertNoGoroutineLeak(t, baseGoroutines, 2, 3*time.Second)
}
```

</details>

### 运行单元测试与长稳压测

```bash
# 根模块 + 全部 7 个 ext/* 扩展模块（含 AST arch_guard_test.go）
go vet ./... && go test -race -count=1 ./...
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo ext/js; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
done

# 混沌长稳压测（覆盖 429/WAF/慢速响应/连接重置/重定向/gzip 及 Goroutine/堆内存/FD 上限）
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)
```

> [!TIP]
> 独立 `GOWORK=off` 校验、`./scripts/verify_release_tags.sh` 以及完整 `//go:build integration` 集成测试矩阵见 [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md)。

## 下一步

- [模块、SPI 与错误速查](/zh-cn/reference/modules-spi.md) — 完整 8 模块索引、预定义错误与集成测试套件
- [架构设计 v5](/zh-cn/reference/architecture.md) — 六大系统不变量与 AST 架构守卫规则
- [常见问题](/zh-cn/guide/faq.md) — 常见线上排查思路与本地文档预览指南
