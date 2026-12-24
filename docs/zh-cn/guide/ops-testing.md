# 运维、CLI 与测试

Anansi Spider 内置 Day-2 运行时控制、无锁延迟直方图观测、只读运维 HTTP 端点、面向 DLQ/检查点/VCR 的命令行工具、确定性 SPI 一致性/VCR 测试套件以及混沌长稳压测工具。

## 暂停/恢复、`HealthMonitor` 与只读 Admin HTTP（`/metrics`）

- **运行时流控**：`eng.Pause()` 挂起 `Frontier.PopBatch`，同时让在途下载、解析、数据刷盘与 Ack 安全完成；`eng.Resume()` 唤醒 Worker 并重置 `HealthMonitor` 停滞检测计时；`eng.Paused()` 返回当前状态。
- **无锁延迟直方图**：`eng.Stats()` 返回 `StatsSnapshot`，包含下载/数据/死信计数以及零分配 32 桶对数延迟直方图（`DownloadLatencyP50`、`DownloadLatencyP95`、`DownloadLatencyP99`、`LatencyBuckets`）。
- **`HealthMonitor` 与 `Notifier`**：周期评估失败率、死信阈值与队列停滞窗口（暂停期间自动抑制误报），支持通过 `WebhookNotifier`、`FeishuNotifier`、`DingTalkNotifier`、`WeComNotifier` 与 `RateLimitedNotifier` 发送告警。
- **只读 `NewAdminHandler`**：零依赖的只读（仅 `GET`/`HEAD`）`http.Handler`，提供 `/healthz`、`/stats`、`/batch` 与 Prometheus `/metrics` 端点，并支持常量时间比较的 Bearer Token 鉴权（`WithAdminBearerToken`）。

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

## 命令行工具（`cmd/anansi`）运维工作流

使用 `cmd/anansi` 检查死信文件、磁盘检查点或 VCR 磁带（自动经 `RedactURL` 脱敏），并在故障恢复期间安全重放失败请求：

```bash
# 0. 检查 CLI 版本与 Go 运行时
go run ./cmd/anansi version

# 1. 检查 DLQ 文件、磁盘检查点或 testkit VCR 磁带（输出脱敏摘要与样本）
go run ./cmd/anansi inspect -file ./deadletters.jsonl -kind dlq -limit 10
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind checkpoint -limit 10

# 2. 执行任何重放前，先按规范化 fp1: 指纹做只读校验与去重预演
go run ./cmd/anansi replay -input ./deadletters.jsonl -validate-only

# 3. 按爬虫名过滤、分配全新 UUIDv7 请求 ID，并导出规范化 WireEnvelope 重放批次
go run ./cmd/anansi replay \
  -input ./deadletters.jsonl \
  -spider catalog \
  -dedup \
  -reset-id \
  -wire \
  -output ./replay.wire.jsonl

# 4. 以受控并发与超时通过 AirSpider 实际执行重放并落盘结果
go run ./cmd/anansi replay \
  -input ./replay.wire.jsonl \
  -execute \
  -out-dir ./replay-out \
  -concurrency 4 \
  -timeout 2m \
  -log-level info
```

## 确定性测试、VCR 磁带与混沌长稳压测

- **SPI 一致性测试套件（`testkit`）**：使用 `RunFrontierConformance`、`RunFilterConformance`、`RunRateLimiterConformance`、`RunProxyPoolConformance`、`RunAccountPoolConformance`、`RunDownloaderSecurityConformance`、`RunPipelineConformance`、`RunTaskStoreConformance` 与 `RunBatchStoreConformance` 校验自定义 SPI 实现。
- **混沌与故障注入（`testkit`）**：内置 `NewChaosServer(t)`、`FaultyFrontier`、`FaultyDownloader`、`FaultyFilter`、`FaultyPipeline` 及 `AssertNoGoroutineLeak`。
- **SSOT 脱敏 VCR 磁带（`testkit.OpenCassette`）**：按 `fp1:` 指纹录制并回放确定性离线测试（`VCRReplayOnly`、`VCRRecord`、`VCRRecordMissing`），自动脱敏 URL 凭证与敏感认证请求头。

### 完整 `testkit` VCR 录制/回放单元测试（`OpenCassette` + `VCRReplayOnly`）

先录制一次夹具（使用 `VCRRecord` / `VCRRecordMissing`），随后在 CI 中严格以 `testkit.VCRReplayOnly` 离线回放——任何未录制 URL 均快速失败返回 `testkit.ErrVCRMiss`，同时用 `testkit.AssertNoGoroutineLeak` 校验零 Goroutine 泄漏：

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

### 运行单元测试、长稳压测与集成测试

```bash
# 根模块 + 全部 6 个 ext/* 扩展模块（包含 AST arch_guard_test.go）
go vet ./... && go test -race -count=1 ./...
for mod in ext/redis ext/sql ext/rod ext/tls ext/selector ext/mongo; do
  (cd "$mod" && go vet ./... && go test -race -count=1 ./...)
done

# 混沌长稳压测（覆盖 429/WAF/慢速响应/连接重置/重定向/gzip 及 Goroutine/堆内存/FD 上限）
(cd benchmarks && GOWORK=off go run ./soak -duration 10s -concurrency 8)

# 集成测试套件（//go:build integration）
(cd ext/redis && go test -race -tags=integration -count=1 ./...)
(cd ext/sql   && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_PG_DSN / ANANSI_TEST_MYSQL_DSN
(cd ext/mongo && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_MONGO_URI
(cd ext/rod   && go test -race -tags=integration -count=1 ./...) # 本机 Chromium/Chrome
(cd ext/tls   && go test -race -tags=integration -count=1 ./...) # 实网 TLS 指纹校验
```

完整的 `GOWORK=off` 校验与发布标签校验命令详见 [生产级实践示例](../recipes.md)。
