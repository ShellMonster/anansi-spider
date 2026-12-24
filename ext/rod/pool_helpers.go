package rod

import (
	"context"
	"errors"
	"sync"
)

// managedPIDs returns the PIDs of currently tracked browser processes (used in
// integration tests to verify zero leaked Chromium processes after Close).
func (p *browserPool) managedPIDs() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	pids := make([]int, 0, len(p.browsers))
	for _, pb := range p.browsers {
		if pb != nil && pb.driver != nil {
			if pid := pb.driver.PID(); pid > 0 {
				pids = append(pids, pid)
			}
		}
	}
	return pids
}

func (p *browserPool) selectBestLocked() *pooledBrowser {
	var best *pooledBrowser
	n := len(p.browsers)
	if n == 0 {
		return nil
	}
	start := int(p.rr % uint64(n))
	for i := 0; i < n; i++ {
		pb := p.browsers[(start+i)%n]
		if pb == nil {
			continue
		}
		if !pb.driver.Alive() {
			pb.retired = true
			continue
		}
		if pb.retired {
			continue
		}
		if best == nil || pb.active < best.active {
			best = pb
		}
	}
	if best != nil {
		p.rr++
	}
	return best
}

func (p *browserPool) pruneDeadLocked(list []*pooledBrowser) ([]*pooledBrowser, []browserDriver) {
	if len(list) == 0 {
		return list, nil
	}
	kept := list[:0]
	var toClose []browserDriver
	for _, pb := range list {
		if pb == nil {
			continue
		}
		if !pb.driver.Alive() {
			pb.retired = true
		}
		if pb.retired && pb.active == 0 {
			toClose = append(toClose, pb.driver)
			continue
		}
		kept = append(kept, pb)
	}
	return kept, toClose
}

func (p *browserPool) removeBrowserLocked(target *pooledBrowser) bool {
	for i, pb := range p.browsers {
		if pb == target {
			p.browsers = append(p.browsers[:i], p.browsers[i+1:]...)
			return true
		}
	}
	return false
}

func (p *browserPool) broadcastLaunchLocked() {
	close(p.launchSignal)
	p.launchSignal = make(chan struct{})
}

func (p *browserPool) finishClosingDrivers(drivers []browserDriver) {
	if len(drivers) == 0 {
		return
	}
	_ = p.closeDrivers(drivers)

	p.mu.Lock()
	p.closingBrowsers -= len(drivers)
	p.broadcastLaunchLocked()
	p.mu.Unlock()
	p.closeWG.Add(-len(drivers))
}

func (p *browserPool) closeDrivers(drivers []browserDriver) error {
	if len(drivers) == 0 {
		return nil
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), p.cfg.CloseTimeout)
	defer cancel()

	if len(drivers) == 1 {
		if drivers[0] == nil {
			return nil
		}
		return drivers[0].Close(closeCtx)
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, drv := range drivers {
		if drv == nil {
			continue
		}
		wg.Add(1)
		go func(d browserDriver) {
			defer wg.Done()
			if err := d.Close(closeCtx); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(drv)
	}
	wg.Wait()
	return errors.Join(errs...)
}
