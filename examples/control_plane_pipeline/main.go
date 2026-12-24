package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"iter"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// ProductRecord is a columnar output record implementing anansi.TableNamer.
type ProductRecord struct {
	ID       int64  `anansi:"id,unique" json:"id"`
	Category string `anansi:"category" json:"category"`
	Name     string `anansi:"name,update" json:"name"`
	URL      string `anansi:"url" json:"url"`
}

func (ProductRecord) TableName() string { return "products" }

type apiProduct struct {
	ID       int64  `json:"id"`
	Category string `json:"category"`
	Name     string `json:"name"`
}

// --- Zero-dep in-memory Control Plane SPI implementations (ADR-09) ---

type memTaskStore struct {
	mu    sync.Mutex
	tasks []anansi.SeedTask
}

func (s *memTaskStore) ClaimBatch(_ context.Context, spider, owner string, limit int, leaseTTL time.Duration) ([]anansi.SeedTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var claimed []anansi.SeedTask
	for i := range s.tasks {
		if len(claimed) >= limit {
			break
		}
		if s.tasks[i].Spider == spider && s.tasks[i].State == anansi.TaskPending {
			s.tasks[i].State = anansi.TaskRunning
			s.tasks[i].LeaseOwner = owner
			s.tasks[i].LeaseUntil = now.Add(leaseTTL)
			s.tasks[i].Attempts++
			s.tasks[i].UpdatedAt = now
			claimed = append(claimed, s.tasks[i])
		}
	}
	return claimed, nil
}

func (s *memTaskStore) MarkDone(_ context.Context, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.tasks {
		if s.tasks[i].ID == taskID {
			s.tasks[i].State = anansi.TaskDone
			s.tasks[i].UpdatedAt = time.Now()
			return nil
		}
	}
	return fmt.Errorf("task %q not found", taskID)
}

func (s *memTaskStore) MarkFailed(_ context.Context, taskID string, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.tasks {
		if s.tasks[i].ID == taskID {
			s.tasks[i].State = anansi.TaskFailed
			s.tasks[i].LastError = reason
			s.tasks[i].UpdatedAt = time.Now()
			return nil
		}
	}
	return fmt.Errorf("task %q not found", taskID)
}

func (s *memTaskStore) ReclaimExpired(_ context.Context, spider string, now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for i := range s.tasks {
		if s.tasks[i].Spider == spider &&
			s.tasks[i].State == anansi.TaskRunning &&
			!s.tasks[i].LeaseUntil.IsZero() &&
			!s.tasks[i].LeaseUntil.After(now) {
			s.tasks[i].State = anansi.TaskPending
			s.tasks[i].LeaseOwner = ""
			s.tasks[i].LeaseUntil = time.Time{}
			n++
		}
	}
	return n, nil
}

func (s *memTaskStore) AllSettled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tasks {
		if t.State != anansi.TaskDone && t.State != anansi.TaskFailed {
			return false
		}
	}
	return true
}

func (s *memTaskStore) Close() error { return nil }

type memBatchStore struct {
	mu      sync.Mutex
	batches map[string]*anansi.BatchRecord
	total   int64
}

func newMemBatchStore(totalTasks int64) *memBatchStore {
	return &memBatchStore{
		batches: make(map[string]*anansi.BatchRecord),
		total:   totalTasks,
	}
}

func (s *memBatchStore) CurrentBatch(_ context.Context, spider string) (*anansi.BatchRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.batches[spider]
	if !ok {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func (s *memBatchStore) AdvanceBatch(_ context.Context, spider string, prevVersion int64) (*anansi.BatchRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.batches[spider]; ok && cur.Version != prevVersion {
		return nil, errors.New("batch version mismatch")
	}
	next := &anansi.BatchRecord{
		Spider:     spider,
		Version:    prevVersion + 1,
		StartedAt:  time.Now(),
		TotalTasks: s.total,
	}
	s.batches[spider] = next
	cp := *next
	return &cp, nil
}

func (s *memBatchStore) UpdateProgress(_ context.Context, spider string, version int64, doneDelta, failedDelta int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.batches[spider]
	if !ok || rec.Version != version {
		return nil
	}
	rec.DoneTasks += doneDelta
	rec.FailedTasks += failedDelta
	return nil
}

func (s *memBatchStore) Close() error { return nil }

// --- Data Plane Spider ---

type catalogSpider struct{}

func (catalogSpider) Name() string { return "control-plane-catalog" }

// Seed is empty because the Control Plane TaskCoordinator/BatchCoordinator
// pumps durable SeedTasks into the Frontier asynchronously.
func (catalogSpider) Seed(_ context.Context) iter.Seq2[*anansi.Request, error] {
	return func(func(*anansi.Request, error) bool) {}
}

func (catalogSpider) Register(r *anansi.Router) {
	r.Handle("product", func(_ context.Context, scope *anansi.Scope, resp *anansi.Response) error {
		p, err := resp.JSON[apiProduct]()
		if err != nil {
			return err
		}
		return scope.EmitItem[ProductRecord](ProductRecord{
			ID:       p.ID,
			Category: p.Category,
			Name:     p.Name,
			URL:      resp.URL,
		})
	})
}

func startLocalDemoServer() (string, func(context.Context) error, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/products/", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/products/"))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"id":%d,"category":"widgets","name":"Catalog Item #%d"}`, id, id)
	})

	srv := &http.Server{Handler: mux}
	go func() {
		_ = srv.Serve(ln)
	}()
	return "http://" + ln.Addr().String(), srv.Shutdown, nil
}

func main() {
	outDir := flag.String("out", "", "directory for CSV and JSONL output (defaults to a temporary directory)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	baseURL, shutdownSrv, err := startLocalDemoServer()
	if err != nil {
		logger.Error("failed to start demo server", slog.Any("err", err))
		os.Exit(1)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = shutdownSrv(ctx)
	}()

	dir := *outDir
	if dir == "" {
		dir, err = os.MkdirTemp("", "anansi-control-plane-*")
		if err != nil {
			logger.Error("failed to create output directory", slog.Any("err", err))
			os.Exit(1)
		}
	}

	spider := catalogSpider{}
	now := time.Now()
	seedTasks := make([]anansi.SeedTask, 0, 5)
	for i := 1; i <= 5; i++ {
		seedTasks = append(seedTasks, anansi.SeedTask{
			ID:           fmt.Sprintf("seed-%d", i),
			Spider:       spider.Name(),
			BatchVersion: 1,
			State:        anansi.TaskPending,
			Payload:      []byte(fmt.Sprintf("%s/products/%d", baseURL, i)),
			MaxAttempts:  3,
			CreatedAt:    now,
			UpdatedAt:    now,
		})
	}

	taskStore := &memTaskStore{tasks: seedTasks}
	batchStore := newMemBatchStore(int64(len(seedTasks)))
	frontier := anansi.NewMemoryFrontier()
	defer frontier.Close()

	// Control Plane: BatchCoordinator wraps TaskCoordinator, pumping SeedTasks
	// into the Frontier and tracking monotonic batch progress via EventListener.
	batchCoord := anansi.NewBatchCoordinator(
		anansi.BatchCoordinatorConfig{
			TaskCoordinatorConfig: anansi.TaskCoordinatorConfig{
				Spider:          spider.Name(),
				PollInterval:    20 * time.Millisecond,
				ReclaimInterval: 200 * time.Millisecond,
				TaskLeaseTTL:    10 * time.Second,
				LowWatermark:    16,
				ClaimBatchSize:  8,
				Logger:          logger,
			},
			BatchInterval: time.Hour,
		},
		taskStore,
		batchStore,
		frontier,
		nil, // nil DistributedLock runs in single-instance leader mode
		func(task anansi.SeedTask) ([]*anansi.Request, error) {
			return []*anansi.Request{
				anansi.NewRequest(string(task.Payload), anansi.WithHandler("product")),
			}, nil
		},
	)

	csvPipe := anansi.NewCSVPipeline(dir)
	defer csvPipe.Close()
	jsonlPipe := anansi.NewJSONLPipeline(dir)
	defer jsonlPipe.Close()

	dl := anansi.NewHTTPDownloader(anansi.WithRequestTimeout(5 * time.Second))
	defer dl.Close()

	// Data Plane: Engine enforces AllowedHostsMiddleware, RateRule pacing,
	// writes columnar batches to both CSV and JSONL pipelines, and emits
	// TaskCommitted/TaskDeadLettered events back to BatchCoordinator.
	eng := anansi.NewEngine(
		anansi.WithFrontier(frontier),
		anansi.WithDownloader(dl),
		anansi.WithMiddleware(anansi.AllowedHostsMiddleware("127.0.0.1")),
		anansi.WithRateLimit(anansi.DomainPolicyRule("127.0.0.1", anansi.RateRule{
			Rate:           25,
			Burst:          5,
			MaxConcurrency: 4,
		})),
		anansi.WithPipeline(csvPipe, jsonlPipe),
		anansi.WithEventListener(batchCoord),
		anansi.WithConcurrency(4),
		anansi.WithItemBatchSize(10),
		anansi.WithItemFlushInterval(30*time.Millisecond),
		anansi.WithPollInterval(15*time.Millisecond),
		anansi.WithKeepAlive(true),
		anansi.WithLogger(logger),
	)
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coordCtx, cancelCoord := context.WithCancel(ctx)
	var coordWg sync.WaitGroup
	coordWg.Go(func() {
		_ = batchCoord.Run(coordCtx)
	})

	// Stop Engine and Coordinator cleanly once all batch SeedTasks settle.
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if taskStore.AllSettled() {
					cancelCoord()
					eng.Stop()
					return
				}
			}
		}
	}()

	if err := eng.Run(ctx, spider); err != nil {
		logger.Error("engine run failed", slog.Any("err", err))
		os.Exit(1)
	}
	cancelCoord()
	coordWg.Wait()

	if err := csvPipe.Close(); err != nil {
		logger.Error("close csv pipeline", slog.Any("err", err))
		os.Exit(1)
	}
	if err := jsonlPipe.Close(); err != nil {
		logger.Error("close jsonl pipeline", slog.Any("err", err))
		os.Exit(1)
	}

	prog := batchCoord.Progress()
	fmt.Printf("Batch v%d complete: done=%d failed=%d total=%d\n",
		prog.Version, prog.DoneTasks, prog.FailedTasks, prog.TotalTasks)

	for _, name := range []string{"products.csv", "products.jsonl"} {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			logger.Error("read output file", slog.String("path", path), slog.Any("err", err))
			os.Exit(1)
		}
		fmt.Printf("\n--- %s ---\n%s", path, string(data))
	}
}
