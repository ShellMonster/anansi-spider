# 运维、CLI 与测试

Anansi Spider 内置 Day-2 运行时控制、无锁延迟直方图观测、只读运维 HTTP 端点、面向 DLQ/检查点/VCR 的命令行工具、确定性 SPI 一致性/VCR 测试套件以及混沌长稳压测工具。

## 暂停/恢复、`HealthMonitor` 与只读 Admin HTTP

- **运行时流控**：`eng.Pause()` 挂起 `Frontier.PopBatch`，同时让在途下载、解析、数据刷盘与 Ack 安全完成；`eng.Resume()` 唤醒 Worker 并重置 `HealthMonitor` 停滞检测计时；`eng.Paused()` 返回当前状态。
- **无锁延迟直方图**：`eng.Stats()` 返回 `StatsSnapshot`，包含下载/数据/死信计数以及零分配 32 桶对数延迟直方图（`DownloadLatencyP50`、`DownloadLatencyP95`、`DownloadLatencyP99`、`LatencyBuckets`）。
- **`HealthMonitor` 与 `Notifier`**：周期评估失败率、死信阈值与队列停滞窗口（暂停期间自动抑制误报），支持通过 `WebhookNotifier`、`FeishuNotifier`、`DingTalkNotifier`、`WeComNotifier` 与 `RateLimitedNotifier` 发送告警。
- **只读 `NewAdminHandler`**：零依赖的只读（仅 `GET`/`HEAD`）`http.Handler`，提供 `/healthz`、`/stats`、`/batch` 与 Prometheus `/metrics` 端点，并支持常量时间比较的 Bearer Token 鉴权（`WithAdminBearerToken`）。

```go
package main

import (
	"net/http"
	"os"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func wireObservability(spider anansi.Spider, pipe anansi.Pipeline) (*anansi.Engine, http.Handler, error) {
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
		return nil, nil, err
	}

	admin := anansi.NewAdminHandler(
		anansi.WithAdminEngine(eng),
		anansi.WithAdminBearerToken(os.Getenv("ANANSI_ADMIN_TOKEN")),
	)
	return eng, admin, nil
}
```

## 命令行工具（`cmd/anansi`）

用于检查死信文件、磁盘检查点或 VCR 磁带（自动经 `RedactURL` 脱敏），并对校验通过的请求执行重放：

```bash
# 打印 CLI 版本与 Go 运行时
go run ./cmd/anansi version

# 校验并去重 JSONL 死信（DLQ）或请求文件
go run ./cmd/anansi replay -input deadletters.jsonl -validate-only

# 规范化并去重输出新的重放文件（添加 -wire 可封装为 WireEnvelope JSON）
go run ./cmd/anansi replay -input deadletters.jsonl -output replay.jsonl

# 直接通过 AirSpider 重放已校验请求并将结果写入 JSONL 目录
go run ./cmd/anansi replay -input deadletters.jsonl -execute -out-dir ./replay-out -concurrency 4

# 检查 DLQ、磁盘检查点或 testkit VCR 磁带文件（输出脱敏摘要与样本）
go run ./cmd/anansi inspect -file ./checkpoints/checkpoint.json -kind auto -limit 10
```

## 确定性测试、VCR 磁带与混沌长稳压测

- **SPI 一致性测试套件（`testkit`）**：使用 `RunFrontierConformance`、`RunFilterConformance`、`RunRateLimiterConformance`、`RunProxyPoolConformance`、`RunAccountPoolConformance`、`RunDownloaderSecurityConformance`、`RunPipelineConformance`、`RunTaskStoreConformance` 与 `RunBatchStoreConformance` 校验自定义 SPI 实现。
- **混沌与故障注入（`testkit`）**：内置 `NewChaosServer(t)`、`FaultyFrontier`、`FaultyDownloader`、`FaultyFilter`、`FaultyPipeline` 及 `AssertNoGoroutineLeak`。
- **SSOT 脱敏 VCR 磁带（`testkit.OpenCassette`）**：按 `fp1:` 指纹录制并回放确定性离线测试（`VCRReplayOnly`、`VCRRecord`、`VCRRecordMissing`），自动脱敏 URL 凭证与敏感认证请求头：

```go
package main

import (
	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/ShellMonster/anansi-spider/testkit"
)

func buildVCRDownloader() (anansi.Downloader, func() error, error) {
	cassette, err := testkit.OpenCassette("testdata/catalog.vcr.jsonl", testkit.VCRRecordMissing)
	if err != nil {
		return nil, nil, err
	}
	baseDL := anansi.NewHTTPDownloader()
	dl := cassette.Downloader(baseDL)
	return dl, func() error {
		_ = baseDL.Close()
		return cassette.Close()
	}, nil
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
(cd benchmarks && go run ./soak -duration 10s -concurrency 8)

# 集成测试套件（//go:build integration）
(cd ext/redis && go test -race -tags=integration -count=1 ./...)
(cd ext/sql   && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_PG_DSN / ANANSI_TEST_MYSQL_DSN
(cd ext/mongo && go test -race -tags=integration -count=1 ./...) # ANANSI_TEST_MONGO_URI
(cd ext/rod   && go test -race -tags=integration -count=1 ./...) # 本机 Chromium/Chrome
(cd ext/tls   && go test -race -tags=integration -count=1 ./...) # 实网 TLS 指纹校验
```

完整的 `GOWORK=off` 校验与发布标签校验命令详见 [生产级实践示例](../../recipes.zh-CN.md)。
