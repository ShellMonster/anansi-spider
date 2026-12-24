package rod

import (
	"context"
	"sync"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// ErrClosed is returned when Download is called on a closed RenderDownloader.
// It aliases anansi.ErrDownloaderClosed for cross-downloader sentinel parity.
var ErrClosed = anansi.ErrDownloaderClosed

type pooledBrowser struct {
	driver  browserDriver
	active  int
	uses    int
	retired bool
}

// browserPool manages a bounded semaphore of concurrent BrowserContext borrows
// backed by up to MaxBrowsers reusable Chromium processes.
//
// Zero context.Context values are stored in browserPool or pooledBrowser (ADR-05).
type browserPool struct {
	cfg      Config
	factory  browserFactory
	sem      chan struct{}
	closedCh chan struct{}

	mu              sync.Mutex
	closed          bool
	browsers        []*pooledBrowser
	rr              uint64
	pendingLaunches int
	closingBrowsers int
	launchSignal    chan struct{}
	launchCancels   map[uint64]context.CancelFunc
	nextLaunchID    uint64

	launchWG  sync.WaitGroup
	closeWG   sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func newBrowserPool(cfg Config, factory browserFactory) *browserPool {
	p := &browserPool{
		cfg:           cfg,
		factory:       factory,
		sem:           make(chan struct{}, cfg.PoolSize),
		closedCh:      make(chan struct{}),
		launchSignal:  make(chan struct{}),
		launchCancels: make(map[uint64]context.CancelFunc),
	}
	if notifier, ok := factory.(interface{ setOnExit(func()) }); ok {
		notifier.setOnExit(p.notifyExit)
	}
	return p
}

func (p *browserPool) notifyExit() {
	p.mu.Lock()
	if !p.closed {
		p.broadcastLaunchLocked()
	}
	p.mu.Unlock()
}

func (p *browserPool) isClosed() bool {
	select {
	case <-p.closedCh:
		return true
	default:
		return false
	}
}

// Acquire reserves one concurrency slot (bounded by PoolSize) and returns a
// healthy pooledBrowser, launching a new Chromium instance lazily up to
// MaxBrowsers. Every successful Acquire must be paired with Release.
func (p *browserPool) Acquire(ctx context.Context) (*pooledBrowser, error) {
	if p.isClosed() {
		return nil, ErrClosed
	}

	// Reserve one semaphore slot, respecting both ctx cancellation and pool Close.
	select {
	case <-p.closedCh:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.sem <- struct{}{}:
	}

	if p.isClosed() {
		<-p.sem
		return nil, ErrClosed
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			<-p.sem
			return nil, ErrClosed
		}

		var deadToClose []browserDriver
		p.browsers, deadToClose = p.pruneDeadLocked(p.browsers)
		if len(deadToClose) > 0 {
			p.closingBrowsers += len(deadToClose)
			p.closeWG.Add(len(deadToClose))
			p.mu.Unlock()
			p.finishClosingDrivers(deadToClose)
			continue
		}

		best := p.selectBestLocked()
		canLaunch := len(p.browsers)+p.pendingLaunches+p.closingBrowsers < p.cfg.MaxBrowsers

		if best != nil && (best.active == 0 || !canLaunch) {
			best.active++
			best.uses++
			if p.cfg.MaxUsesPerBrowser > 0 && best.uses >= p.cfg.MaxUsesPerBrowser {
				best.retired = true
			}
			p.mu.Unlock()
			return best, nil
		}

		if canLaunch {
			p.pendingLaunches++
			launchID := p.nextLaunchID
			p.nextLaunchID++

			launchCtx, cancel := context.WithCancel(ctx)
			p.launchCancels[launchID] = cancel
			p.launchWG.Add(1)
			p.mu.Unlock()

			drv, err := p.factory.Launch(launchCtx)
			cancel()

			p.mu.Lock()
			delete(p.launchCancels, launchID)
			p.pendingLaunches--
			p.broadcastLaunchLocked()

			if err != nil {
				p.mu.Unlock()
				p.launchWG.Done()
				<-p.sem
				if p.isClosed() {
					return nil, ErrClosed
				}
				return nil, err
			}

			if p.closed {
				p.mu.Unlock()
				closeCtx, closeCancel := context.WithTimeout(context.Background(), p.cfg.CloseTimeout)
				_ = drv.Close(closeCtx)
				closeCancel()
				p.launchWG.Done()
				<-p.sem
				return nil, ErrClosed
			}

			pb := &pooledBrowser{
				driver:  drv,
				active:  1,
				uses:    1,
				retired: p.cfg.MaxUsesPerBrowser > 0 && p.cfg.MaxUsesPerBrowser <= 1,
			}
			p.browsers = append(p.browsers, pb)
			p.mu.Unlock()
			p.launchWG.Done()
			return pb, nil
		}

		// Re-prune before parking: an idle browser may have crashed between
		// pruneDeadLocked and selectBestLocked (marking it retired with active==0).
		p.browsers, deadToClose = p.pruneDeadLocked(p.browsers)
		if len(deadToClose) > 0 {
			p.closingBrowsers += len(deadToClose)
			p.closeWG.Add(len(deadToClose))
			p.mu.Unlock()
			p.finishClosingDrivers(deadToClose)
			continue
		}

		waitCh := p.launchSignal
		p.mu.Unlock()

		select {
		case <-waitCh:
		case <-p.closedCh:
			<-p.sem
			return nil, ErrClosed
		case <-ctx.Done():
			<-p.sem
			return nil, ctx.Err()
		}
	}
}

// Release returns a borrowed browser to the pool and releases its concurrency
// semaphore slot. If healthy is false or the browser reached MaxUsesPerBrowser,
// it is retired and closed once no active sessions remain on it.
func (p *browserPool) Release(pb *pooledBrowser, healthy bool) {
	if pb == nil {
		return
	}

	var toClose browserDriver
	p.mu.Lock()
	if pb.active > 0 {
		pb.active--
	}
	if !healthy || !pb.driver.Alive() {
		pb.retired = true
	}
	if (pb.retired || p.closed) && pb.active == 0 {
		if p.removeBrowserLocked(pb) {
			toClose = pb.driver
			p.closingBrowsers++
			p.closeWG.Add(1)
		}
	}
	p.mu.Unlock()

	<-p.sem

	if toClose != nil {
		p.finishClosingDrivers([]browserDriver{toClose})
	}
}

// Close idempotently shuts down the pool, unblocks waiting Acquire calls,
// aborts in-flight browser launches, and terminates all managed Chromium
// processes.
func (p *browserPool) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.closedCh)
		for id, cancel := range p.launchCancels {
			cancel()
			delete(p.launchCancels, id)
		}
		p.broadcastLaunchLocked()
		p.mu.Unlock()

		// Wait for any in-flight Launch to terminate and clean up its process.
		p.launchWG.Wait()

		p.mu.Lock()
		drivers := make([]browserDriver, 0, len(p.browsers))
		for _, pb := range p.browsers {
			if pb != nil && pb.driver != nil {
				drivers = append(drivers, pb.driver)
			}
		}
		p.browsers = nil
		p.mu.Unlock()

		p.closeErr = p.closeDrivers(drivers)
		// Wait for any retired browsers already closing in Release/Acquire.
		p.closeWG.Wait()
	})
	return p.closeErr
}
