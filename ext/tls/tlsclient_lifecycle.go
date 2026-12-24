package tls

import (
	"time"

	tls_client "github.com/bogdanfinn/tls-client"
)

func (e *tlsClientEngine) maybeSweep(now time.Time) {
	nowNano := now.UnixNano()
	last := e.lastSweep.Load()
	if nowNano-last < int64(e.cfg.ClientCleanupInterval) {
		return
	}
	if !e.lastSweep.CompareAndSwap(last, nowNano) {
		return
	}
	e.PruneIdle()
}

func (e *tlsClientEngine) PruneIdle() int {
	now := e.cfg.now()
	e.mu.Lock()
	pruned, evicted := e.pruneLocked(now)
	e.lastSweep.Store(now.UnixNano())
	e.mu.Unlock()

	e.closeTLSClients(evicted)
	return pruned
}

func (e *tlsClientEngine) pruneLocked(now time.Time) (int, []tls_client.HttpClient) {
	cutoff := now.Add(-e.cfg.ClientPoolTTL).UnixNano()
	var evicted []tls_client.HttpClient
	pruned := 0
	for k, entry := range e.pool {
		expired := !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt)
		idle := entry.lastUsed.Load() <= cutoff
		if expired || idle {
			e.deletePoolEntryLocked(k)
			pruned++
			if c := retireEntryLocked(entry); c != nil {
				evicted = append(evicted, c)
			}
		}
	}
	e.pruneProxyJarsLocked(now, cutoff)
	return pruned, evicted
}

func (e *tlsClientEngine) evictLRULocked() (bool, tls_client.HttpClient) {
	var (
		idleKey   tlsClientKey
		idleTS    int64
		foundIdle bool
		busyKey   tlsClientKey
		busyTS    int64
		foundBusy bool
	)
	for k, entry := range e.pool {
		ts := entry.lastUsed.Load()
		if entry.inFlight == 0 {
			if !foundIdle || ts < idleTS {
				idleKey = k
				idleTS = ts
				foundIdle = true
			}
		} else {
			if !foundBusy || ts < busyTS {
				busyKey = k
				busyTS = ts
				foundBusy = true
			}
		}
	}
	var victimKey tlsClientKey
	switch {
	case foundIdle:
		victimKey = idleKey
	case foundBusy:
		victimKey = busyKey
	default:
		return false, nil
	}
	victim := e.pool[victimKey]
	e.deletePoolEntryLocked(victimKey)
	return true, retireEntryLocked(victim)
}

func (e *tlsClientEngine) evictSession(sessionID string) {
	if sessionID == "" {
		return
	}
	e.mu.Lock()
	e.evictSessionJarsLocked(sessionID)
	var evicted []tls_client.HttpClient
	if bucket := e.poolBySession[sessionID]; len(bucket) > 0 {
		for k := range bucket {
			if entry, ok := e.pool[k]; ok {
				delete(e.pool, k)
				if c := retireEntryLocked(entry); c != nil {
					evicted = append(evicted, c)
				}
			}
		}
		delete(e.poolBySession, sessionID)
	}
	e.mu.Unlock()

	e.closeTLSClients(evicted)
}

func (e *tlsClientEngine) poolSize() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.pool)
}

func (e *tlsClientEngine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	clients := make([]tls_client.HttpClient, 0, len(e.pool))
	for k, entry := range e.pool {
		delete(e.pool, k)
		if c := retireEntryLocked(entry); c != nil {
			clients = append(clients, c)
		}
	}
	clear(e.poolBySession)
	clear(e.proxyJars)
	clear(e.jarsBySession)
	e.mu.Unlock()

	e.closeTLSClients(clients)
	return nil
}

func (e *tlsClientEngine) closeTLSClient(c tls_client.HttpClient) {
	if c == nil {
		return
	}
	c.CloseIdleConnections()
	c.Close()
	e.closedCount.Add(1)
}

func (e *tlsClientEngine) closeTLSClients(clients []tls_client.HttpClient) {
	for _, c := range clients {
		e.closeTLSClient(c)
	}
}
